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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import io.tileverse.parquetry.filter.MatchAction;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.filter.explain.PruningDecision;
import io.tileverse.parquetry.filter.explain.Tier;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.internal.filter.bloom.SplitBlockBloomFilter;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.UuidConverter;

/**
 * Tier-4 (BLOOM_FILTER) evaluator. Inspects a row group's loaded bloom filters: when an equality (or IN-list) predicate
 * value is "definitely absent" from the bloom filter, the row group is eliminated.
 *
 * <p>Bloom filters answer only set-membership questions. The evaluator therefore only acts on {@code Eq} and {@code In}
 * leaves, and only when the column's value hash can be computed from the predicate-side {@link Value}. A probe that
 * cannot rule the value out is {@link PruningDecision.Inconclusive} (the bloom was loaded and consulted). Everything
 * else (range comparisons, IS NULL, BBox, NOT, or no bloom filter loaded) is {@link PruningDecision.NotApplied}.
 *
 * <p>The evaluator assumes the predicate has been normalized (Not pushed to leaves, Always folded, nested And/Or
 * flattened).
 */
final class BloomFilterEvaluator {

    private static final Tier TIER = Tier.BLOOM_FILTER;

    private BloomFilterEvaluator() {}

    /** Evaluates {@code predicate} against the row group's lazily-loaded bloom filters. */
    static PruningDecision evaluate(Predicate predicate, FilterPipeline.BloomFilterLookup blooms) {
        return switch (predicate) {
            case Predicate.Always(boolean value) ->
                value
                        ? new PruningDecision.NotApplied(TIER, "predicate is ALWAYS_TRUE")
                        : new PruningDecision.Eliminated(TIER, "predicate is ALWAYS_FALSE");
            case Predicate.And(List<Predicate> children) -> evalAnd(children, blooms);
            case Predicate.Or(List<Predicate> children) -> evalOr(children, blooms);
            case Predicate.Not _ -> new PruningDecision.NotApplied(TIER, "NOT not handled at BLOOM_FILTER tier");
            case Predicate.Eq(ColumnPath col, Value v) -> evalEq(col, v, blooms);
            case Predicate.In(ColumnPath col, List<Value> values) -> evalIn(col, values, blooms);
            case Predicate.NotEq _ -> new PruningDecision.NotApplied(TIER, "NotEq not handled at BLOOM_FILTER tier");
            case Predicate.Lt _ -> new PruningDecision.NotApplied(TIER, "Lt not handled at BLOOM_FILTER tier");
            case Predicate.LtEq _ -> new PruningDecision.NotApplied(TIER, "LtEq not handled at BLOOM_FILTER tier");
            case Predicate.Gt _ -> new PruningDecision.NotApplied(TIER, "Gt not handled at BLOOM_FILTER tier");
            case Predicate.GtEq _ -> new PruningDecision.NotApplied(TIER, "GtEq not handled at BLOOM_FILTER tier");
            case Predicate.IsNull _ -> new PruningDecision.NotApplied(TIER, "IsNull not handled at BLOOM_FILTER tier");
            case Predicate.IsNotNull _ ->
                new PruningDecision.NotApplied(TIER, "IsNotNull not handled at BLOOM_FILTER tier");
            case Predicate.Spatial _ ->
                new PruningDecision.NotApplied(TIER, "spatial predicate not handled at BLOOM_FILTER tier");
            case Predicate.GeometryFilterPredicate _ ->
                new PruningDecision.NotApplied(TIER, "GeometryFilter not handled at BLOOM_FILTER tier");
            case Predicate.RowIndexExcluded _ ->
                new PruningDecision.NotApplied(TIER, "row-position deletes not handled at BLOOM_FILTER tier");
            case Predicate.Quantified(MatchAction match, Predicate leaf) -> evaluateQuantified(match, leaf, blooms);
        };
    }

    /**
     * The columns with a bloom filter consulted for {@code predicate}: those of its equalities and IN-lists, also under
     * an {@code ANY} over a repeated leaf.
     */
    static Set<ColumnPath> probedColumns(Predicate predicate) {
        Set<ColumnPath> columns = new LinkedHashSet<>();
        addProbedColumns(predicate, columns);
        return columns;
    }

    private static void addProbedColumns(Predicate predicate, Set<ColumnPath> columns) {
        switch (predicate) {
            case Predicate.Eq(ColumnPath column, Value _) -> columns.add(column);
            case Predicate.In(ColumnPath column, List<Value> _) -> columns.add(column);
            case Predicate.And(List<Predicate> children) -> addProbedColumns(children, columns);
            case Predicate.Or(List<Predicate> children) -> addProbedColumns(children, columns);
            case Predicate.Quantified(MatchAction match, Predicate leaf)
            when match == MatchAction.ANY -> addProbedColumns(leaf, columns);
            default -> {
                // no other condition is answered by set membership
            }
        }
    }

    private static void addProbedColumns(List<Predicate> children, Set<ColumnPath> columns) {
        for (Predicate child : children) {
            addProbedColumns(child, columns);
        }
    }

    /**
     * An existential {@code ANY} over a repeated leaf may only eliminate the whole row group: if every probed value is
     * definitely absent from the bloom then no row matches. The bloom tier never reports {@code PassedAll}, but the
     * elimination-only guard is applied uniformly with the other tiers for safety; a row with an empty or all-null list
     * fails {@code ANY} and still needs record-level confirmation. {@code ALL} and {@code ONE} are not decidable here.
     */
    private static PruningDecision evaluateQuantified(
            MatchAction match, Predicate leaf, FilterPipeline.BloomFilterLookup blooms) {
        if (match != MatchAction.ANY) {
            return new PruningDecision.NotApplied(TIER, match + " over a repeated leaf is not pruned by bloom filters");
        }
        PruningDecision inner = evaluate(leaf, blooms);
        if (inner instanceof PruningDecision.Eliminated) {
            return inner;
        }
        return new PruningDecision.NotApplied(
                TIER,
                "ANY over a repeated leaf: row-group elimination only; per-row lists need record-level confirmation");
    }

    /**
     * Eliminates the row group when every child predicate in an AND can be independently eliminated by the bloom tier;
     * otherwise NotApplied. Standard pruning short-circuit: one eliminated child kills the conjunction.
     */
    private static PruningDecision evalAnd(List<Predicate> children, FilterPipeline.BloomFilterLookup blooms) {
        for (Predicate child : children) {
            if (evaluate(child, blooms) instanceof PruningDecision.Eliminated e) {
                return new PruningDecision.Eliminated(TIER, "AND child eliminated: " + e.reason());
            }
        }
        return new PruningDecision.NotApplied(TIER, "no AND child eliminates");
    }

    /**
     * Eliminates the row group only when every OR branch is independently eliminated by the bloom tier; otherwise
     * NotApplied. As with dictionaries, one inconclusive branch keeps the whole disjunction inconclusive.
     */
    private static PruningDecision evalOr(List<Predicate> children, FilterPipeline.BloomFilterLookup blooms) {
        for (Predicate child : children) {
            if (!(evaluate(child, blooms) instanceof PruningDecision.Eliminated)) {
                return new PruningDecision.NotApplied(TIER, "an OR child not eliminated");
            }
        }
        return new PruningDecision.Eliminated(TIER, "all OR children eliminated");
    }

    /** Single equality probe: if the bloom proves the value absent, the row group can't satisfy {@code col == v}. */
    private static PruningDecision evalEq(ColumnPath col, Value v, FilterPipeline.BloomFilterLookup blooms) {
        Optional<FilterPipeline.ColumnBloom> bloom = blooms.get(col);
        if (bloom.isEmpty()) {
            return new PruningDecision.NotApplied(TIER, "Eq " + col.dot() + ": no bloom filter loaded");
        }
        return switch (probe(bloom.get(), v)) {
            case NOT_HASHABLE ->
                new PruningDecision.NotApplied(TIER, "Eq " + col.dot() + ": value/kind not hashable for bloom");
            case MAYBE_PRESENT -> new PruningDecision.Inconclusive(TIER, "Eq " + col.dot() + ": value may be present");
            case ABSENT -> new PruningDecision.Eliminated(TIER, "Eq " + col.dot() + ": value definitely absent");
        };
    }

    /**
     * IN-list pruning: the row group is eliminated only when every list value is provably absent from the column's
     * bloom. If even one value is "maybe present", the predicate can still be satisfied and we can't conclude anything.
     */
    private static PruningDecision evalIn(ColumnPath col, List<Value> values, FilterPipeline.BloomFilterLookup blooms) {
        Optional<FilterPipeline.ColumnBloom> bloom = blooms.get(col);
        if (bloom.isEmpty()) {
            return new PruningDecision.NotApplied(TIER, "In " + col.dot() + ": no bloom filter loaded");
        }
        FilterPipeline.ColumnBloom cb = bloom.get();
        for (Value v : values) {
            Probe probe = probe(cb, v);
            if (probe == Probe.NOT_HASHABLE) {
                return new PruningDecision.NotApplied(TIER, "In " + col.dot() + ": value/kind not hashable for bloom");
            }
            if (probe == Probe.MAYBE_PRESENT) {
                return new PruningDecision.Inconclusive(
                        TIER, "In " + col.dot() + ": at least one value may be present");
            }
        }
        return new PruningDecision.Eliminated(TIER, "In " + col.dot() + ": every value definitely absent");
    }

    /** What the bloom filter tells about the cells equal to a predicate value. */
    private enum Probe {
        ABSENT,
        MAYBE_PRESENT,
        NOT_HASHABLE
    }

    /**
     * Probes the bloom for the cells equal to {@code v}. A NaN literal equals NaN cells of any payload, each payload
     * hashing apart, and the bloom never rules it out. A floating-point zero equals both zeros; their hashes differ,
     * and both are probed.
     */
    private static Probe probe(FilterPipeline.ColumnBloom cb, Value v) {
        if (ValueComparison.isNaN(v)) {
            return Probe.NOT_HASHABLE;
        }
        Probe probe = probeHash(cb, v);
        if (probe == Probe.ABSENT && isFloatingZero(v)) {
            return probeHash(cb, otherZero(v));
        }
        return probe;
    }

    private static Probe probeHash(FilterPipeline.ColumnBloom cb, Value v) {
        OptionalLong hash = hashFor(v, cb.kind(), cb.logicalType());
        if (hash.isEmpty()) {
            return Probe.NOT_HASHABLE;
        }
        return cb.bloom().mightContain(hash.getAsLong()) ? Probe.MAYBE_PRESENT : Probe.ABSENT;
    }

    private static boolean isFloatingZero(Value v) {
        return switch (v) {
            case Value.FloatVal(float value) -> value == 0.0f;
            case Value.DoubleVal(double value) -> value == 0.0d;
            default -> false;
        };
    }

    /** The zero of the opposite sign; negating a zero flips its sign bit. */
    private static Value otherZero(Value zero) {
        return switch (zero) {
            case Value.FloatVal(float value) -> new Value.FloatVal(-value);
            case Value.DoubleVal(double value) -> new Value.DoubleVal(-value);
            default -> throw new IllegalArgumentException("not a floating-point zero: " + zero);
        };
    }

    /**
     * Maps a predicate-side {@link Value} to its bloom-filter hash, honoring Parquet's plain-encoding rule.
     *
     * <p>Timestamp and time values require the column's logical type to determine the storage unit (MILLIS / MICROS /
     * NANOS). Without a matching logical type the hash cannot be computed correctly; those cases return empty and
     * degrade to NotApplied at the call site - which is always safe. A timestamp beyond the instants of INT64 in that
     * unit has no stored integer to hash and returns empty as well, as does a date beyond the days of INT32. Decimal
     * values have no defined bloom-filter hash and also reach the empty default. Returns empty when the column kind /
     * value combination has no defined bloom hash (e.g. an INT96 column or a type mismatch); the caller degrades those
     * to NotApplied.
     */
    @SuppressWarnings("java:S7475") // palantirJavaFormat 2.90 cannot parse bare _ in nested record patterns
    private static OptionalLong hashFor(Value v, PrimitiveKind kind, Optional<LogicalType> logicalType) {
        return switch (v) {
            case Value.BoolVal _ -> OptionalLong.empty();
            case Value.IntVal(int qv)
            when kind == PrimitiveKind.INT32 -> OptionalLong.of(SplitBlockBloomFilter.hashInt32(qv));
            case Value.LongVal(long qv)
            when kind == PrimitiveKind.INT64 -> OptionalLong.of(SplitBlockBloomFilter.hashInt64(qv));
            case Value.FloatVal(float qv)
            when kind == PrimitiveKind.FLOAT -> OptionalLong.of(SplitBlockBloomFilter.hashFloat(qv));
            case Value.DoubleVal(double qv)
            when kind == PrimitiveKind.DOUBLE -> OptionalLong.of(SplitBlockBloomFilter.hashDouble(qv));
            case Value.StringVal(String qv)
            when kind == PrimitiveKind.BYTE_ARRAY ->
                OptionalLong.of(SplitBlockBloomFilter.hashBytes(qv.getBytes(StandardCharsets.UTF_8)));
            case Value.BinaryVal(MemorySegment qv)
            when kind == PrimitiveKind.BYTE_ARRAY || kind == PrimitiveKind.FIXED_LEN_BYTE_ARRAY ->
                OptionalLong.of(hashSegment(qv));
            case Value.UuidVal(UUID qv)
            when kind == PrimitiveKind.FIXED_LEN_BYTE_ARRAY ->
                OptionalLong.of(hashSegment(UuidConverter.toReadOnlySegment(qv)));
            case Value.DateVal(LocalDate qv) when kind == PrimitiveKind.INT32 -> hashOfDate(qv);
            case Value.TimestampVal(LocalDateTime qv, boolean _)
            when kind == PrimitiveKind.INT64
                    && logicalType.orElse(null)
                            instanceof LogicalType.Timestamp(boolean _, LogicalType.TimeUnit unit) ->
                hashOfTimestamp(qv, unit);
            case Value.TimeVal(java.time.LocalTime qv)
            when kind == PrimitiveKind.INT64
                    && logicalType.orElse(null) instanceof LogicalType.Time(boolean _, LogicalType.TimeUnit unit) ->
                OptionalLong.of(SplitBlockBloomFilter.hashInt64(TemporalValues.toTimeUnit(qv, unit)));
            default -> OptionalLong.empty();
        };
    }

    /** The hash of the days stored for {@code date}; empty beyond the days of INT32. */
    private static OptionalLong hashOfDate(LocalDate date) {
        OptionalInt stored = TemporalValues.toEpochDayIfInRange(date);
        if (stored.isEmpty()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(SplitBlockBloomFilter.hashInt32(stored.getAsInt()));
    }

    /** The hash of the integer stored for {@code timestamp}; empty beyond the instants of INT64 in {@code unit}. */
    private static OptionalLong hashOfTimestamp(LocalDateTime timestamp, LogicalType.TimeUnit unit) {
        OptionalLong stored = TemporalValues.toEpochUnitIfInRange(timestamp, unit);
        if (stored.isEmpty()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(SplitBlockBloomFilter.hashInt64(stored.getAsLong()));
    }

    /** Hashes a segment's bytes by extracting them into a primitive array (no position disturbance to worry about). */
    private static long hashSegment(MemorySegment segment) {
        byte[] bytes = segment.toArray(JAVA_BYTE);
        return SplitBlockBloomFilter.hashBytes(bytes);
    }
}
