/*
 * (c) Copyright 2026 Multiversio LLC. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.tileverse.parquetry.internal.filter;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;

import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.RowRanges;
import io.tileverse.parquetry.filter.explain.ExplainPlan;
import io.tileverse.parquetry.filter.explain.PruningDecision;
import io.tileverse.parquetry.filter.explain.RowGroupOutcome;
import io.tileverse.parquetry.filter.explain.RowGroupPlan;
import io.tileverse.parquetry.filter.explain.Tier;
import io.tileverse.parquetry.filter.explain.TierReasons;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.internal.filter.bloom.SplitBlockBloomFilter;
import io.tileverse.parquetry.internal.filter.spatial.EmptyBoundsSource;
import io.tileverse.parquetry.internal.filter.spatial.SpatialBoundsSource;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;

/**
 * The a-priori filter pipeline: given a normalized predicate and per-row-group lookups for stats, page indexes and
 * bloom filters, produces an {@link ExplainPlan} describing what each tier decided. No actual column data is read; the
 * pipeline only consumes metadata that callers have already loaded.
 */
public final class FilterPipeline {

    private FilterPipeline() {}

    /**
     * Per-row-group inputs the pipeline needs to evaluate the a-priori tiers. Any lookup may return empty entries for a
     * given column, in which case the corresponding tier degrades to {@link PruningDecision.NotApplied}.
     *
     * @param rowCount total rows in the row group; surfaces in {@link RowGroupPlan#rowCount()} and lets the stats tier
     *     check counts like null-count vs row-count
     * @param stats lookup for the STATS tier: the decoded statistics of each column (min/max, null and value counts)
     * @param spatialBounds source for the SPATIAL tier (per-row-group geometry bounding boxes from native GeoParquet
     *     2.0 statistics); {@link EmptyBoundsSource#INSTANCE} when the file has no usable geometry bounds
     * @param pageIndexes lookup for the COLUMN_INDEX tier: the page index of each column, with its statistics
     * @param blooms lookup for the BLOOM_FILTER tier; returns the column's loaded split-block bloom filter when one was
     *     written
     * @param projectedCompressedBytes total compressed byte size of this row group's projected leaf column chunks; the
     *     pipeline sums it across non-eliminated row groups into {@link ExplainPlan#estimatedBytesRead()}. A group
     *     whose outcome is {@link RowGroupOutcome#ELIMINATED} contributes nothing.
     * @param rowPositionBase the position in the file of the first row of the row group
     * @param rowPositionPages the pages of any column of the row group, used by the row-position delete tier to find
     *     where pages start; empty when the read leaves that tier off or no column has a page index
     */
    public record RowGroupInputs(
            long rowCount,
            StatsEvaluator.TypedColumns stats,
            SpatialBoundsSource spatialBounds,
            PageIndexLookup pageIndexes,
            BloomFilterLookup blooms,
            long projectedCompressedBytes,
            long rowPositionBase,
            Optional<PageIndex> rowPositionPages) {

        /**
         * Backwards-compatible three-arg constructor for callers that don't yet wire spatial bounds or a bloom-filter
         * lookup; defaults the spatial source to {@link EmptyBoundsSource#INSTANCE} (the SPATIAL tier degrades to
         * {@link PruningDecision.NotApplied}), the blooms to {@link FilterPipeline#emptyBloomLookup()}, and the
         * projected compressed bytes to zero (callers that want a byte estimate use the full constructor). The
         * row-position pruning inputs default to inert (zero base offset, no page boundaries).
         */
        public RowGroupInputs(long rowCount, StatsEvaluator.TypedColumns stats, PageIndexLookup pageIndexes) {
            this(
                    rowCount,
                    stats,
                    EmptyBoundsSource.INSTANCE,
                    pageIndexes,
                    emptyBloomLookup(),
                    0L,
                    0L,
                    Optional.empty());
        }
    }

    /**
     * Per-column input to the statistics-tier filter evaluator: the column's primitive kind, the chunk's minimum and
     * maximum bounds, how many of its values are null, how many values it holds with the nulls included (for a repeated
     * leaf, one per element and one per empty or null list), an optional logical type annotation (present when the file
     * schema annotates the column, absent for plain physical columns), and what the NaN count recorded by the writer
     * tells about the NaN cells of the chunk ({@link NaNCells#POSSIBLE} without a recorded count). The kind tells the
     * evaluator how to decode the bound bytes, and the logical type drives typed decoding (e.g. INT64 annotated as a
     * timestamp decodes to {@link io.tileverse.parquetry.filter.Value.TimestampVal} rather than a raw {@code LongVal}).
     *
     * <p>Each bound holds the PLAIN-encoded bytes that the pruning tiers compare against, and is empty when the writer
     * recorded none. The two segments are read-only windows onto the footer form retained by the reader and stay valid
     * for as long as that form lives.
     */
    public record ColumnStats(
            PrimitiveKind kind,
            Optional<MemorySegment> minValue,
            Optional<MemorySegment> maxValue,
            OptionalLong nullCount,
            long valueCount,
            Optional<LogicalType> logicalType,
            NaNCells nans) {}

    /**
     * Per-column input to the BLOOM_FILTER-tier evaluator: the column's primitive kind (drives the Parquet
     * plain-encoding hash) plus its loaded {@link SplitBlockBloomFilter}.
     */
    public record ColumnBloom(PrimitiveKind kind, SplitBlockBloomFilter bloom, Optional<LogicalType> logicalType) {
        /** Back-compat constructor for call sites that do not pass a logical type. */
        public ColumnBloom(PrimitiveKind kind, SplitBlockBloomFilter bloom) {
            this(kind, bloom, Optional.empty());
        }
    }

    /**
     * Resolves {@link ColumnStats} for a given column path within a row group. The filter pipeline implements this on
     * top of a {@code RowGroup}'s column-chunk list and the file schema; tests can supply a tiny map-based lookup.
     */
    @FunctionalInterface
    public interface ColumnStatsLookup {

        /** Returns the {@link ColumnStats} for {@code path}, or empty if the column has no statistics. */
        Optional<ColumnStats> get(ColumnPath path);
    }

    /**
     * Resolves the {@link PageIndex} of a column within a row group, with the statistics of its pages. Returns empty
     * when the column has no page index.
     */
    @FunctionalInterface
    public interface PageIndexLookup {

        Optional<PageIndex> get(ColumnPath path);

        /**
         * Reads the page statistics of every path in {@code paths} together, ahead of the {@link #get} calls that ask
         * for them. The default does nothing, which leaves each column to load itself on its first lookup.
         */
        default void warm(List<ColumnPath> paths) {
            // intentional no-op: a lookup with nothing to read ahead lets each column load on demand
        }
    }

    /**
     * Resolves the loaded {@link ColumnBloom} for a given column path within a row group. Returns empty when the column
     * has no bloom filter or the bytes haven't been fetched. The lookup is expected to fetch lazily; the evaluator only
     * asks for columns the predicate touches.
     */
    @FunctionalInterface
    public interface BloomFilterLookup {

        Optional<ColumnBloom> get(ColumnPath path);
    }

    /**
     * Reads the bloom filters of several row groups in one call. The BLOOM_FILTER tier runs last, when the other tiers
     * have settled which row groups need it.
     */
    @FunctionalInterface
    public interface BloomReadAhead {

        /** Reads nothing ahead. The lookups read each bloom filter on its own. */
        BloomReadAhead NONE = (rowGroups, _) -> rowGroups.size();

        /**
         * Reads the bloom filters of {@code columns} for the first row groups of {@code rowGroups}.
         *
         * @param rowGroups the ordinals of the row groups left to the tier, in file order; never empty
         * @param columns the columns probed by the tier
         * @return the number of row groups covered by the call, at least one. The tier evaluates them before it asks
         *     for the next ones.
         */
        int read(List<Integer> rowGroups, Set<ColumnPath> columns);
    }

    /** A {@link BloomFilterLookup} that never resolves a column - used as the default when no blooms are wired. */
    public static BloomFilterLookup emptyBloomLookup() {
        return path -> Optional.empty();
    }

    /**
     * Runs the pipeline with each tier enabled. Equivalent to {@link #evaluate(ParquetSchema, Projection, Predicate,
     * List, Set)} with no disabled tier.
     */
    public static ExplainPlan evaluate(
            ParquetSchema fileSchema,
            Projection projection,
            Predicate originalPredicate,
            List<RowGroupInputs> rowGroups) {
        return evaluate(fileSchema, projection, originalPredicate, rowGroups, Set.of());
    }

    /**
     * Runs the pipeline without reading bloom filters ahead. Equivalent to {@link #evaluate(ParquetSchema, Projection,
     * Predicate, List, Set, BloomReadAhead)} with {@link BloomReadAhead#NONE}.
     */
    public static ExplainPlan evaluate(
            ParquetSchema fileSchema,
            Projection projection,
            Predicate originalPredicate,
            List<RowGroupInputs> rowGroups,
            Set<Tier> disabledTiers) {
        return evaluate(fileSchema, projection, originalPredicate, rowGroups, disabledTiers, BloomReadAhead.NONE);
    }

    /**
     * Runs the pipeline. The BLOOM_FILTER tier runs after the other tiers have run on each row group.
     *
     * @param fileSchema the file's full schema (used for predicate validation and the explain plan)
     * @param projection projected columns (used only to record the projected schema in the plan)
     * @param originalPredicate the predicate as the caller wrote it; will be normalized before evaluation
     * @param rowGroups one {@link RowGroupInputs} per row group in the file, in file order
     * @param disabledTiers the tiers turned off by the read; each row group reports such a tier as
     *     {@link PruningDecision.NotApplied}, and the plan lists them
     * @param bloomReadAhead reads the bloom filters of the row groups left to the BLOOM_FILTER tier
     */
    public static ExplainPlan evaluate(
            ParquetSchema fileSchema,
            Projection projection,
            Predicate originalPredicate,
            List<RowGroupInputs> rowGroups,
            Set<Tier> disabledTiers,
            BloomReadAhead bloomReadAhead) {
        Predicate normalized = PredicateNormalizer.normalizeAndValidate(originalPredicate, fileSchema);
        ParquetSchema projectedSchema = projectionOf(fileSchema, projection);
        List<RowGroupPlan> plans = new ArrayList<>(rowGroups.size());
        for (int i = 0; i < rowGroups.size(); i++) {
            plans.add(evaluateBeforeBlooms(i, rowGroups.get(i), normalized, disabledTiers));
        }
        evaluateBlooms(plans, rowGroups, normalized, disabledTiers, bloomReadAhead);
        long rowsScanned = 0;
        long bytesRead = 0;
        for (int i = 0; i < rowGroups.size(); i++) {
            rowsScanned += survivingRowsForOutcome(plans.get(i));
            bytesRead += projectedBytesForOutcome(plans.get(i), rowGroups.get(i));
        }
        return new ExplainPlan(
                fileSchema,
                projectedSchema,
                originalPredicate,
                normalized,
                plans,
                rowsScanned,
                bytesRead,
                disabledTiers,
                Optional.empty());
    }

    /**
     * The projected compressed bytes a row group contributes to {@link ExplainPlan#estimatedBytesRead()}: its full
     * projected-chunk size when the group survives, zero when it is eliminated. This stays at whole-chunk granularity;
     * page-level refinement is not applied here even when the COLUMN_INDEX tier narrowed the surviving rows to specific
     * pages, because the estimate is meant as an upper bound on the bytes a read would fetch.
     */
    private static long projectedBytesForOutcome(RowGroupPlan plan, RowGroupInputs inputs) {
        if (plan.outcome() == RowGroupOutcome.ELIMINATED) {
            return 0L;
        }
        return inputs.projectedCompressedBytes();
    }

    /**
     * The plan of a row group after the tiers before BLOOM_FILTER. That tier is left to run on a FULL or PARTIAL one.
     */
    private static RowGroupPlan evaluateBeforeBlooms(
            int index, RowGroupInputs inputs, Predicate normalized, Set<Tier> disabledTiers) {
        if (inputs.rowCount() == 0L) {
            return withoutRows(index);
        }
        if (normalized instanceof Predicate.RowIndexExcluded) {
            return evaluateRowPositionDeletes(index, inputs, normalized, disabledTiers);
        }
        List<PruningDecision> tierDecisions = new ArrayList<>(5);
        Optional<RowRanges> surviving = Optional.empty();

        PruningDecision statsDecision = decide(
                Tier.STATS,
                disabledTiers,
                () -> StatsEvaluator.evaluate(normalized, inputs.stats(), inputs.rowCount()));
        tierDecisions.add(statsDecision);
        if (statsDecision instanceof PruningDecision.Eliminated) {
            return new RowGroupPlan(
                    index, inputs.rowCount(), tierDecisions, RowGroupOutcome.ELIMINATED, surviving, Optional.empty());
        }
        // A negative row count, from a corrupt footer, must never be added to a count.
        if (statsDecision instanceof PruningDecision.PassedAll && inputs.rowCount() > 0) {
            return new RowGroupPlan(
                    index, inputs.rowCount(), tierDecisions, RowGroupOutcome.MATCHED, surviving, Optional.empty());
        }

        PruningDecision spatialDecision = decide(
                Tier.SPATIAL,
                disabledTiers,
                () -> SpatialBoundsEvaluator.evaluate(normalized, inputs.spatialBounds(), index));
        tierDecisions.add(spatialDecision);
        if (spatialDecision instanceof PruningDecision.Eliminated) {
            return new RowGroupPlan(
                    index, inputs.rowCount(), tierDecisions, RowGroupOutcome.ELIMINATED, surviving, Optional.empty());
        }

        PruningDecision indexDecision = decide(
                Tier.COLUMN_INDEX,
                disabledTiers,
                () -> ColumnIndexEvaluator.evaluate(normalized, inputs.pageIndexes(), inputs.rowCount()));
        tierDecisions.add(indexDecision);
        if (indexDecision instanceof PruningDecision.Eliminated) {
            return new RowGroupPlan(
                    index, inputs.rowCount(), tierDecisions, RowGroupOutcome.ELIMINATED, surviving, Optional.empty());
        }
        if (indexDecision instanceof PruningDecision.NarrowedTo n) {
            surviving = Optional.of(n.ranges());
        }

        RowGroupOutcome outcome = surviving.isPresent() ? RowGroupOutcome.PARTIAL : RowGroupOutcome.FULL;
        return new RowGroupPlan(index, inputs.rowCount(), tierDecisions, outcome, surviving, Optional.empty());
    }

    /**
     * Runs the BLOOM_FILTER tier on the row groups of {@code plans} left undecided, and replaces their plans. The row
     * groups are known before the first bloom filter is read, and {@code readAhead} reads the filters of several of
     * them at once.
     */
    private static void evaluateBlooms(
            List<RowGroupPlan> plans,
            List<RowGroupInputs> rowGroups,
            Predicate normalized,
            Set<Tier> disabledTiers,
            BloomReadAhead readAhead) {
        boolean disabled = disabledTiers.contains(Tier.BLOOM_FILTER);
        Set<ColumnPath> probed = disabled ? Set.of() : BloomFilterEvaluator.probedColumns(normalized);
        List<Integer> undecided = undecidedRowGroups(plans, normalized);
        int done = 0;
        while (done < undecided.size()) {
            List<Integer> left = undecided.subList(done, undecided.size());
            int covered = probed.isEmpty() ? left.size() : readAhead.read(left, probed);
            for (int rowGroup : left.subList(0, covered)) {
                BloomFilterLookup blooms = rowGroups.get(rowGroup).blooms();
                PruningDecision decision = decide(
                        Tier.BLOOM_FILTER, disabledTiers, () -> BloomFilterEvaluator.evaluate(normalized, blooms));
                plans.set(rowGroup, withBloomDecision(plans.get(rowGroup), decision));
            }
            done += covered;
        }
    }

    /** The ordinals of the FULL and PARTIAL row groups. The tier does not apply to row-position deletes alone. */
    private static List<Integer> undecidedRowGroups(List<RowGroupPlan> plans, Predicate normalized) {
        if (normalized instanceof Predicate.RowIndexExcluded) {
            return List.of();
        }
        List<Integer> undecided = new ArrayList<>();
        for (RowGroupPlan plan : plans) {
            if (plan.outcome() == RowGroupOutcome.FULL || plan.outcome() == RowGroupOutcome.PARTIAL) {
                undecided.add(plan.index());
            }
        }
        return undecided;
    }

    private static RowGroupPlan withBloomDecision(RowGroupPlan plan, PruningDecision decision) {
        List<PruningDecision> decisions = new ArrayList<>(plan.tiers());
        decisions.add(decision);
        boolean eliminated = decision instanceof PruningDecision.Eliminated;
        RowGroupOutcome outcome = eliminated ? RowGroupOutcome.ELIMINATED : plan.outcome();
        return new RowGroupPlan(
                plan.index(), plan.rowCount(), decisions, outcome, plan.survivingRows(), plan.execution());
    }

    /**
     * The plan of a row group with no rows: skipped before any tier runs, with no tier decision. Its column chunks hold
     * nothing to read, and pyarrow writes them in a form that fails when fetched.
     */
    private static RowGroupPlan withoutRows(int index) {
        return new RowGroupPlan(index, 0L, List.of(), RowGroupOutcome.ELIMINATED, Optional.empty(), Optional.empty());
    }

    /**
     * Evaluates a bare {@link Predicate.RowIndexExcluded} from its deleted-position range alone, with no column data
     * read. The row-group tier eliminates a fully-deleted group or passes an untouched one as MATCHED (no per-row check
     * needed); a partly-deleted group descends to the page tier, which drops fully-deleted pages and leaves the rest
     * for record-level evaluation.
     */
    private static RowGroupPlan evaluateRowPositionDeletes(
            int index, RowGroupInputs inputs, Predicate normalized, Set<Tier> disabledTiers) {
        List<PruningDecision> tierDecisions = new ArrayList<>(2);
        long base = inputs.rowPositionBase();
        long rowCount = inputs.rowCount();

        PruningDecision rowGroupDecision = RowPositionEvaluator.evaluateRowGroup(normalized, base, rowCount);
        tierDecisions.add(rowGroupDecision);
        if (rowGroupDecision instanceof PruningDecision.Eliminated) {
            return new RowGroupPlan(
                    index, rowCount, tierDecisions, RowGroupOutcome.ELIMINATED, Optional.empty(), Optional.empty());
        }
        if (rowGroupDecision instanceof PruningDecision.PassedAll && rowCount > 0) {
            return new RowGroupPlan(
                    index, rowCount, tierDecisions, RowGroupOutcome.MATCHED, Optional.empty(), Optional.empty());
        }

        PruningDecision pageDecision = decide(
                Tier.COLUMN_INDEX,
                disabledTiers,
                () -> RowPositionEvaluator.evaluatePages(normalized, base, rowCount, inputs.rowPositionPages()));
        tierDecisions.add(pageDecision);
        if (pageDecision instanceof PruningDecision.Eliminated) {
            return new RowGroupPlan(
                    index, rowCount, tierDecisions, RowGroupOutcome.ELIMINATED, Optional.empty(), Optional.empty());
        }
        if (pageDecision instanceof PruningDecision.NarrowedTo narrowed) {
            return new RowGroupPlan(
                    index,
                    rowCount,
                    tierDecisions,
                    RowGroupOutcome.PARTIAL,
                    Optional.of(narrowed.ranges()),
                    Optional.empty());
        }
        return new RowGroupPlan(
                index, rowCount, tierDecisions, RowGroupOutcome.FULL, Optional.empty(), Optional.empty());
    }

    /**
     * The decision of {@code tier}: {@link PruningDecision.NotApplied} when the read turned the tier off, which lets
     * the row group continue to later tiers as if the tier proved nothing, and the outcome of {@code evaluation}
     * otherwise.
     */
    private static PruningDecision decide(Tier tier, Set<Tier> disabledTiers, Supplier<PruningDecision> evaluation) {
        if (disabledTiers.contains(tier)) {
            return new PruningDecision.NotApplied(tier, TierReasons.disabled(tier));
        }
        return evaluation.get();
    }

    private static long survivingRowsForOutcome(RowGroupPlan plan) {
        return switch (plan.outcome()) {
            case ELIMINATED -> 0L;
            case PARTIAL -> plan.survivingRows().map(RowRanges::totalRows).orElse(plan.rowCount());
            case FULL, MATCHED -> plan.rowCount();
        };
    }

    private static ParquetSchema projectionOf(ParquetSchema fileSchema, Projection projection) {
        return switch (projection) {
            case Projection.All _ -> fileSchema;
            case Projection.Of of -> fileSchema.project(of.physicalColumns());
        };
    }

    /** Defensive copy of an empty list as the no-row-groups input. */
    @SuppressWarnings("unused")
    public static List<RowGroupInputs> empty() {
        return Collections.emptyList();
    }
}
