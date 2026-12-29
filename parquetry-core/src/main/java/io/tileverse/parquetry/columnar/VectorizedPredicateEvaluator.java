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
package io.tileverse.parquetry.columnar;

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import java.util.function.IntPredicate;
import java.util.function.IntToLongFunction;

import io.tileverse.parquetry.filter.GeometryFilter;
import io.tileverse.parquetry.filter.MatchAction;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.RowPositionSet;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.internal.filter.ComparisonOperator;
import io.tileverse.parquetry.internal.filter.DecimalValues;
import io.tileverse.parquetry.internal.filter.RecordAccessors;
import io.tileverse.parquetry.internal.filter.RecordLevelEvaluator;
import io.tileverse.parquetry.internal.filter.TemporalValues;
import io.tileverse.parquetry.internal.filter.ValueComparison;
import io.tileverse.parquetry.internal.filter.spatial.WkbEnvelope;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.SchemaNode;

/**
 * Evaluates a normalized predicate against one {@link ParquetRecordBatch} columnar-style, returning the {@link BitSet}
 * of matching rows. Calling {@code cardinality()} on the result yields the match count with no row materialization.
 * Null-only predicates resolve to validity-mask popcounts; comparisons scan a typed array and intersect with validity.
 *
 * <p>Semantics match {@link io.tileverse.parquetry.internal.filter.RecordLevelEvaluator} exactly: a value comparison
 * against a null row never matches, {@link Predicate.IsNull} / {@link Predicate.IsNotNull} are the only predicates
 * whose result depends on null presence, and a null geometry has no spatial truth value (excluded from both a spatial
 * predicate and its negation). The predicate must already be normalized (Not pushed to leaves, Always folded, And/Or
 * flattened).
 */
public final class VectorizedPredicateEvaluator {

    private VectorizedPredicateEvaluator() {}

    /** Returns the bitset of rows in {@code batch} that satisfy {@code predicate}. */
    @SuppressWarnings({"java:S3776", "java:S7475"})
    public static BitSet eval(Predicate predicate, ParquetRecordBatch batch) {
        int rowCount = batch.rowCount();
        return switch (predicate) {
            case Predicate.Always(boolean value) -> value ? all(rowCount) : new BitSet(rowCount);
            case Predicate.And(List<Predicate> children) -> and(children, batch, all(rowCount));
            case Predicate.Or(List<Predicate> children) -> or(children, batch);
            // A null geometry has no spatial truth value and is excluded from both a spatial predicate and its
            // negation; the masks scan valid rows only. A plain bit-flip over [0,rowCount) would wrongly turn
            // null-geometry rows into matches, hence these dedicated negated arms ahead of the generic Not.
            case Predicate.Not(Predicate.Spatial spatial) -> spatialMask(batch, spatial, rowCount, true);
            case Predicate.Not(Predicate.GeometryFilterPredicate(GeometryFilter<?> filter)) ->
                geometryMask(batch, filter, rowCount, true);
            case Predicate.Not(Predicate child) -> negate(eval(child, batch), rowCount);
            case Predicate.IsNull(ColumnPath col) -> nulls(batch, col, rowCount);
            case Predicate.IsNotNull(ColumnPath col) -> validityOf(batch, col);
            case Predicate.Eq(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.EQ);
            case Predicate.NotEq(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.NOT_EQ);
            case Predicate.Lt(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.LT);
            case Predicate.LtEq(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.LT_EQ);
            case Predicate.Gt(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.GT);
            case Predicate.GtEq(ColumnPath col, Value v) -> compareMask(batch, col, v, ComparisonOperator.GT_EQ);
            case Predicate.In(ColumnPath col, List<Value> values) -> inMask(batch, col, values);
            case Predicate.Spatial spatial -> spatialMask(batch, spatial, rowCount, false);
            case Predicate.GeometryFilterPredicate(GeometryFilter<?> filter) ->
                geometryMask(batch, filter, rowCount, false);
            case Predicate.RowIndexExcluded(ColumnPath col, RowPositionSet deleted) ->
                rowPositionMask(batch, col, deleted, rowCount);
            case Predicate.Quantified q -> quantifiedMask(q, batch, rowCount);
        };
    }

    /** The rows of {@code rows} in {@code batch} satisfying {@code predicate}. */
    public static BitSet evalWithin(Predicate predicate, ParquetRecordBatch batch, BitSet rows) {
        BitSet candidates = (BitSet) rows.clone();
        if (predicate instanceof Predicate.And(List<Predicate> children)) {
            return and(children, batch, candidates);
        }
        return and(List.of(predicate), batch, candidates);
    }

    // Keeps each row whose synthesized absolute position is not a deleted position. The reader places the non-null
    // long position column at the caller-named row-position path; a row survives when deleted.contains(position) is
    // false.
    private static BitSet rowPositionMask(
            ParquetRecordBatch batch, ColumnPath col, RowPositionSet deleted, int rowCount) {
        ColumnVector vector = vectorOf(batch, col);
        if (!(vector instanceof LongVector positions)) {
            throw new IllegalStateException(
                    "row-position column " + col.dot() + " is not present as a long for a RowIndexExcluded predicate");
        }
        BitSet out = new BitSet(rowCount);
        for (int row = 0; row < rowCount; row++) {
            if (!deleted.contains(positions.getLong(row))) {
                out.set(row);
            }
        }
        return out;
    }

    private static BitSet quantifiedMask(Predicate.Quantified quantified, ParquetRecordBatch batch, int rowCount) {
        return quantifiedMask(quantified, batch, rowCount, null);
    }

    /**
     * The rows with the elements asked for by {@code quantified}. The record-level evaluator tests a row over its
     * materialized list or map. An {@code ANY} over a leaf in level form is tested over the entries of that leaf alone,
     * which builds no list or map and needs no other leaf of it.
     */
    private static BitSet quantifiedMask(
            Predicate.Quantified quantified, ParquetRecordBatch batch, int rowCount, BitSet restriction) {
        Predicate.Quantified lowered = lowerTemporalLiterals(quantified, batch);
        IntPredicate rowTest = anyEntryTest(lowered, batch)
                .orElse(row -> RecordLevelEvaluator.test(lowered, RecordAccessors.of(batch.materialize(row))));
        BitSet matches = new BitSet(rowCount);
        int row = (restriction == null) ? 0 : restriction.nextSetBit(0);
        while (row >= 0 && row < rowCount) {
            if (rowTest.test(row)) {
                matches.set(row);
            }
            row = (restriction == null) ? row + 1 : restriction.nextSetBit(row + 1);
        }
        return matches;
    }

    /**
     * The row test of an {@code ANY} over a leaf of a top-level list or map in level form, or empty for any other
     * quantified condition. An entry without a value stands for a null element, a null list or an empty one alike. A
     * condition matching null elements must tell them apart, and it has no such test.
     */
    private static Optional<IntPredicate> anyEntryTest(Predicate.Quantified quantified, ParquetRecordBatch batch) {
        Predicate condition = quantified.leaf();
        if (quantified.match() != MatchAction.ANY || RecordLevelEvaluator.matchesNullElement(condition)) {
            return Optional.empty();
        }
        ColumnPath leaf = Predicate.columns(condition).iterator().next();
        ColumnVector column = batch.columns().get(ColumnPath.of(leaf.part(0)));
        if (!(column instanceof LevelSource source) || source.leaf(leaf) == null) {
            return Optional.empty();
        }
        ColumnVector entries = source.leaf(leaf);
        IntSequence rowStarts = source.levels(leaf).rowStarts();
        return Optional.of(
                row -> anyEntryMatches(condition, leaf, entries, rowStarts.get(row), rowStarts.get(row + 1)));
    }

    private static boolean anyEntryMatches(
            Predicate condition, ColumnPath leaf, ColumnVector entries, int from, int to) {
        for (int entry = from; entry < to; entry++) {
            if (!entries.isNull(entry) && RecordLevelEvaluator.testElement(condition, leaf, entries.get(entry))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The quantified comparison with its timestamp and time literals lowered to the integers stored by the leaf. The
     * per-row test compares the elements as materialized, and a timestamp or time leaf materializes its stored
     * integers.
     */
    private static Predicate.Quantified lowerTemporalLiterals(
            Predicate.Quantified quantified, ParquetRecordBatch batch) {
        Predicate leaf = lowerTemporalLiterals(quantified.leaf(), batch);
        return new Predicate.Quantified(quantified.match(), leaf);
    }

    private static Predicate lowerTemporalLiterals(Predicate leaf, ParquetRecordBatch batch) {
        return switch (leaf) {
            case Predicate.And(List<Predicate> children) -> new Predicate.And(lowerEach(children, batch));
            case Predicate.Or(List<Predicate> children) -> new Predicate.Or(lowerEach(children, batch));
            case Predicate.Not(Predicate negated) -> new Predicate.Not(lowerTemporalLiterals(negated, batch));
            case Predicate.Eq(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.EQ, v, Predicate.Eq::new, batch);
            case Predicate.NotEq(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.NOT_EQ, v, Predicate.NotEq::new, batch);
            case Predicate.Lt(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.LT, v, Predicate.Lt::new, batch);
            case Predicate.LtEq(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.LT_EQ, v, Predicate.LtEq::new, batch);
            case Predicate.Gt(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.GT, v, Predicate.Gt::new, batch);
            case Predicate.GtEq(ColumnPath col, Value v) ->
                loweredComparison(col, ComparisonOperator.GT_EQ, v, Predicate.GtEq::new, batch);
            case Predicate.In(ColumnPath col, List<Value> values) ->
                new Predicate.In(col, loweredValues(col, values, batch));
            default -> leaf;
        };
    }

    private static List<Predicate> lowerEach(List<Predicate> leaves, ParquetRecordBatch batch) {
        List<Predicate> lowered = new ArrayList<>(leaves.size());
        for (Predicate leaf : leaves) {
            lowered.add(lowerTemporalLiterals(leaf, batch));
        }
        return lowered;
    }

    /**
     * The comparison of the elements of {@code col} with {@code literal}, over the integers stored by the leaf. A
     * timestamp beyond the range of the leaf compares the same way with each element, and the comparison becomes a test
     * holding for each element or for none.
     */
    private static Predicate loweredComparison(
            ColumnPath col,
            ComparisonOperator op,
            Value literal,
            BiFunction<ColumnPath, Value, Predicate> comparison,
            ParquetRecordBatch batch) {
        if (!isStoredAsInteger(literal, batch, col)) {
            return comparison.apply(col, literal);
        }
        return switch (storedTemporal(literal, batch, col)) {
            case StoredTemporal.InRange(long stored) -> comparison.apply(col, new Value.LongVal(stored));
            case StoredTemporal.OutOfRange(int elementComparison) ->
                sameForEachElement(col, op.holds(elementComparison));
        };
    }

    // The per-row test sees the elements holding a value: IS NOT NULL holds for each of them, and an IN list without
    // values for none.
    private static Predicate sameForEachElement(ColumnPath col, boolean holds) {
        return holds ? new Predicate.IsNotNull(col) : new Predicate.In(col, List.of());
    }

    /**
     * The values of an IN list as stored by the leaf, without the timestamps beyond its range: no element holds one.
     */
    private static List<Value> loweredValues(ColumnPath col, List<Value> values, ParquetRecordBatch batch) {
        List<Value> lowered = new ArrayList<>(values.size());
        for (Value value : values) {
            if (!isStoredAsInteger(value, batch, col)) {
                lowered.add(value);
            } else if (storedTemporal(value, batch, col) instanceof StoredTemporal.InRange(long stored)) {
                lowered.add(new Value.LongVal(stored));
            }
        }
        return lowered;
    }

    /** Whether {@code literal} is a timestamp on an INT64 timestamp leaf, or a time of day on an INT64 time leaf. */
    private static boolean isStoredAsInteger(Value literal, ParquetRecordBatch batch, ColumnPath col) {
        if (!isInt64Leaf(batch, col)) {
            return false;
        }
        LogicalType leafType = leafLogicalType(batch, col).orElse(null);
        boolean timestamp = literal instanceof Value.TimestampVal && leafType instanceof LogicalType.Timestamp;
        boolean time = literal instanceof Value.TimeVal && leafType instanceof LogicalType.Time;
        return timestamp || time;
    }

    private static boolean isInt64Leaf(ParquetRecordBatch batch, ColumnPath col) {
        SchemaNode node = batch.projectedSchema().find(col).orElse(null);
        return node instanceof SchemaNode.Primitive leaf && leaf.kind() == PrimitiveKind.INT64;
    }

    private static BitSet all(int rowCount) {
        BitSet bits = new BitSet(rowCount);
        bits.set(0, rowCount);
        return bits;
    }

    // Evaluate the cheap, columnar children first to build the candidate set, then run the expensive per-row gates
    // (geometry/spatial WKB, quantified) only over rows that survived. Without this an `attribute AND intersects(...)`
    // would build a JTS geometry for every row in the batch rather than the few the attribute filter keeps. AND is
    // commutative, hence the result is identical; only the wasted work on already-excluded rows is removed. This method
    // narrows {@code candidates} in place and returns it.
    private static BitSet and(List<Predicate> children, ParquetRecordBatch batch, BitSet candidates) {
        List<Predicate> expensive = null;
        for (Predicate child : children) {
            if (isExpensive(child)) {
                if (expensive == null) {
                    expensive = new ArrayList<>();
                }
                expensive.add(child);
                continue;
            }
            candidates.and(eval(child, batch));
            if (candidates.isEmpty()) {
                return candidates;
            }
        }
        if (expensive != null) {
            for (Predicate child : expensive) {
                candidates.and(evalRestricted(child, batch, candidates));
                if (candidates.isEmpty()) {
                    return candidates;
                }
            }
        }
        return candidates;
    }

    // The per-row geometry/spatial gates and the quantified per-row fallback build or materialize per row; the columnar
    // leaves only scan a typed array. Deferring the former behind the latter inside an AND is the whole point of the
    // short-circuit above.
    private static boolean isExpensive(Predicate predicate) {
        return switch (predicate) {
            case Predicate.Spatial _ -> true;
            case Predicate.GeometryFilterPredicate _ -> true;
            case Predicate.Quantified _ -> true;
            case Predicate.Not(Predicate.Spatial _) -> true;
            case Predicate.Not(Predicate.GeometryFilterPredicate _) -> true;
            default -> false;
        };
    }

    // Evaluates an expensive child only over the rows still set in {@code restriction}, mirroring the matching arms of
    // {@link #eval}. Only the expensive leaves {@link #isExpensive} defers are restriction-aware.
    private static BitSet evalRestricted(Predicate child, ParquetRecordBatch batch, BitSet restriction) {
        int rowCount = batch.rowCount();
        return switch (child) {
            case Predicate.Spatial spatial -> spatialMask(batch, spatial, rowCount, false, restriction);
            case Predicate.Not(Predicate.Spatial spatial) -> spatialMask(batch, spatial, rowCount, true, restriction);
            case Predicate.GeometryFilterPredicate(GeometryFilter<?> filter) ->
                geometryMask(batch, filter, rowCount, false, restriction);
            case Predicate.Not(Predicate.GeometryFilterPredicate(GeometryFilter<?> filter)) ->
                geometryMask(batch, filter, rowCount, true, restriction);
            case Predicate.Quantified q -> quantifiedMask(q, batch, rowCount, restriction);
            default -> eval(child, batch);
        };
    }

    // Valid rows the AND short-circuit has not already excluded. A null restriction means no upstream filter (an
    // expensive leaf evaluated standalone); then every valid row is a candidate.
    private static BitSet candidateRows(Validity validity, BitSet restriction) {
        BitSet rows = validity.copy();
        if (restriction != null) {
            rows.and(restriction);
        }
        return rows;
    }

    private static BitSet or(List<Predicate> children, ParquetRecordBatch batch) {
        BitSet acc = new BitSet(batch.rowCount());
        for (Predicate child : children) {
            acc.or(eval(child, batch));
        }
        return acc;
    }

    private static BitSet negate(BitSet mask, int rowCount) {
        BitSet flipped = new BitSet(rowCount);
        flipped.set(0, rowCount);
        flipped.andNot(mask);
        return flipped;
    }

    /**
     * The batch's vector for {@code col}. A predicate reaches this evaluator only after the normalizer validated its
     * columns against the file schema and the scan projection included them, hence an absent vector is a broken
     * invariant rather than a caller error.
     */
    private static ColumnVector vectorOf(ParquetRecordBatch batch, ColumnPath col) {
        ColumnVector vector = batch.columns().get(col);
        if (vector == null) {
            throw new IllegalStateException("the record batch has no column vector for " + col.dot());
        }
        return vector;
    }

    private static BitSet validityOf(ParquetRecordBatch batch, ColumnPath col) {
        return vectorOf(batch, col).validity().copy();
    }

    private static BitSet nulls(ParquetRecordBatch batch, ColumnPath col, int rowCount) {
        BitSet nullMask = vectorOf(batch, col).validity().copy();
        nullMask.flip(0, rowCount);
        return nullMask;
    }

    // S6541 (Brain Method): the per-vector-type loops are an intentional dispatch table on the hot count path.
    // Collapsing them to lower the metric would reintroduce per-row megamorphic dispatch (see the in-body note).
    @SuppressWarnings({"java:S3776", "java:S6541"})
    private static BitSet compareMask(ParquetRecordBatch batch, ColumnPath col, Value v, ComparisonOperator op) {
        ColumnVector vec = vectorOf(batch, col);
        Validity validity = vec.validity();
        BitSet out = new BitSet(batch.rowCount());
        // The per-vector-type loops below are intentional: this is the hot row-counting path, and monomorphic loops
        // keep each comparison boxing-free and avoid a per-row megamorphic functional-interface call. Do not collapse
        // them into a single loop driven by a shared lambda.
        switch (vec) {
            case IntVector iv -> {
                if (v instanceof Value.DecimalVal(BigDecimal query)) {
                    integerDecimalMask(iv::getInt, validity, query, decimalScale(batch, col), op, out);
                } else {
                    for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                        if (op.holds(ValueComparison.compareInt(iv.getInt(r), v))) {
                            out.set(r);
                        }
                    }
                }
            }
            case LongVector lv -> {
                if (v instanceof Value.DecimalVal(BigDecimal query)) {
                    integerDecimalMask(lv::getLong, validity, query, decimalScale(batch, col), op, out);
                } else if (v instanceof Value.TimestampVal || v instanceof Value.TimeVal) {
                    temporalMask(lv, validity, storedTemporal(v, batch, col), op, out);
                } else {
                    for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                        if (op.holds(ValueComparison.compareLong(lv.getLong(r), v))) {
                            out.set(r);
                        }
                    }
                }
            }
            case DoubleVector dv -> doubleMask(dv, validity, v, op, out);
            case FloatVector fv -> floatMask(fv, validity, v, op, out);
            case BooleanVector bvec -> {
                for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                    if (op.holds(ValueComparison.compareBoolean(bvec.getBoolean(r), v))) {
                        out.set(r);
                    }
                }
            }
            case BinaryVector bin -> {
                for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                    if (op.holds(ValueComparison.compareBinary(bin.get(r), v))) {
                        out.set(r);
                    }
                }
            }
            case FixedLenBinaryVector fixed -> {
                if (v instanceof Value.DecimalVal(BigDecimal query)) {
                    decimalMask(
                            fixed, validity, query, decimalScale(batch, col), decimalByteLength(batch, col), op, out);
                } else {
                    for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                        if (op.holds(ValueComparison.compareBinary(fixed.get(r), v))) {
                            out.set(r);
                        }
                    }
                }
            }
            case Int96Vector int96 -> {
                for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                    if (op.holds(ValueComparison.compareBinary(int96.get(r), v))) {
                        out.set(r);
                    }
                }
            }
            default -> {
                /* nested leaf kind (list/map/struct/variant): no scalar comparison */
            }
        }
        return out;
    }

    // The literal is resolved once per column, leaving one primitive IEEE 754 comparison per row. A literal of another
    // type cannot reach a floating-point column past validation, and has no comparison with its cells.
    private static void doubleMask(DoubleVector dv, Validity validity, Value v, ComparisonOperator op, BitSet out) {
        double literal = ValueComparison.floatingValue(v);
        for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
            if (op.holds(dv.getDouble(r), literal)) {
                out.set(r);
            }
        }
    }

    // A float cell widens to double exactly, comparing as the double literal does.
    private static void floatMask(FloatVector fv, Validity validity, Value v, ComparisonOperator op, BitSet out) {
        double literal = ValueComparison.floatingValue(v);
        for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
            if (op.holds(fv.getFloat(r), literal)) {
                out.set(r);
            }
        }
    }

    /**
     * Compares the stored integers of a timestamp or time column with a temporal literal. A timestamp beyond the range
     * of the column compares the same way with each cell: the comparison holds for each cell or for none.
     */
    private static void temporalMask(
            LongVector cells, Validity validity, StoredTemporal literal, ComparisonOperator op, BitSet out) {
        switch (literal) {
            case StoredTemporal.InRange(long stored) -> storedIntegerMask(cells, validity, stored, op, out);
            case StoredTemporal.OutOfRange(int cellComparison) -> sameOutcomeMask(validity, op, cellComparison, out);
        }
    }

    private static void storedIntegerMask(
            LongVector cells, Validity validity, long stored, ComparisonOperator op, BitSet out) {
        for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
            if (op.holds(Long.compare(cells.getLong(r), stored))) {
                out.set(r);
            }
        }
    }

    /** The mask of a comparison with the same outcome for the cells holding a value: each of them, or none. */
    private static void sameOutcomeMask(Validity validity, ComparisonOperator op, int comparison, BitSet out) {
        if (op.holds(comparison)) {
            out.or(validity.copy());
        }
    }

    private static StoredTemporal storedTemporal(Value v, ParquetRecordBatch batch, ColumnPath col) {
        LogicalType leaf = leafLogicalType(batch, col)
                .orElseThrow(() ->
                        new IllegalStateException("temporal query on column without a logical type: " + col.dot()));
        return switch (v) {
            case Value.TimestampVal(LocalDateTime dt, boolean _)
            when leaf instanceof LogicalType.Timestamp(boolean _, LogicalType.TimeUnit unit) ->
                StoredTemporal.ofTimestamp(dt, unit);
            case Value.TimeVal(LocalTime t)
            when leaf instanceof LogicalType.Time(boolean _, LogicalType.TimeUnit unit) ->
                new StoredTemporal.InRange(TemporalValues.toTimeUnit(t, unit));
            default -> throw new IllegalStateException("temporal path reached with " + v + " and leaf " + leaf);
        };
    }

    /** A timestamp or time literal as compared with the stored integers of a column. */
    private sealed interface StoredTemporal {

        LocalDateTime EPOCH = LocalDateTime.of(1970, 1, 1, 0, 0);

        /** The integer stored for the literal in the unit of the column. */
        record InRange(long stored) implements StoredTemporal {}

        /**
         * A timestamp beyond the instants of INT64 in the unit of the column.
         *
         * @param cellComparison the sign of {@code cell - literal}, the same for each cell: negative for a literal
         *     later than the range, positive for an earlier one
         */
        record OutOfRange(int cellComparison) implements StoredTemporal {}

        static StoredTemporal ofTimestamp(LocalDateTime timestamp, LogicalType.TimeUnit unit) {
            OptionalLong stored = TemporalValues.toEpochUnitIfInRange(timestamp, unit);
            if (stored.isPresent()) {
                return new InRange(stored.getAsLong());
            }
            // The epoch lies within the range: a timestamp out of range and after the epoch is later than the range.
            boolean laterThanTheRange = timestamp.isAfter(EPOCH);
            return new OutOfRange(laterThanTheRange ? -1 : 1);
        }
    }

    // A matching scale and a cell of at most 8 bytes compare as primitive longs (no allocation); a wider cell, a
    // scale mismatch, or a query whose unscaled value overflows a signed long falls back to an exact BigDecimal
    // comparison at the column scale. The fast path requires the query to fit in a signed long because it compares
    // against a cell decoded as one; bitLength() < 64 admits exactly [-2^63, 2^63-1], matching signedLong's range, and
    // keeps an oversized query from truncating and flipping the comparison sign.
    private static void decimalMask(
            FixedLenBinaryVector fixed,
            Validity validity,
            BigDecimal query,
            int columnScale,
            int byteLength,
            ComparisonOperator op,
            BitSet out) {
        if (query.scale() == columnScale
                && byteLength >= 1
                && byteLength <= 8
                && query.unscaledValue().bitLength() < 64) {
            long queryUnscaled = query.unscaledValue().longValue();
            for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                if (op.holds(Long.compare(DecimalValues.signedLong(fixed.get(r)), queryUnscaled))) {
                    out.set(r);
                }
            }
            return;
        }
        for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
            if (op.holds(DecimalValues.toBigDecimal(fixed.get(r), columnScale).compareTo(query))) {
                out.set(r);
            }
        }
    }

    // An INT32 or INT64 decimal cell holds the unscaled value at the column scale. A query at that scale whose
    // unscaled value fits a signed long compares as two longs; any other query compares exactly through BigDecimal.
    // The bitLength() < 64 guard admits exactly [-2^63, 2^63-1] and keeps an oversized query from truncating and
    // flipping the comparison sign.
    private static void integerDecimalMask(
            IntToLongFunction unscaledAt,
            Validity validity,
            BigDecimal query,
            int columnScale,
            ComparisonOperator op,
            BitSet out) {
        if (query.scale() == columnScale && query.unscaledValue().bitLength() < 64) {
            long queryUnscaled = query.unscaledValue().longValue();
            for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
                if (op.holds(Long.compare(unscaledAt.applyAsLong(r), queryUnscaled))) {
                    out.set(r);
                }
            }
            return;
        }
        for (int r = validity.nextSetBit(0); r >= 0; r = validity.nextSetBit(r + 1)) {
            if (op.holds(
                    BigDecimal.valueOf(unscaledAt.applyAsLong(r), columnScale).compareTo(query))) {
                out.set(r);
            }
        }
    }

    private static Optional<LogicalType> leafLogicalType(ParquetRecordBatch batch, ColumnPath col) {
        return batch.projectedSchema()
                .find(col)
                .flatMap(node -> node instanceof SchemaNode.Primitive p ? p.logicalType() : Optional.empty());
    }

    private static int decimalScale(ParquetRecordBatch batch, ColumnPath col) {
        return leafLogicalType(batch, col)
                .filter(LogicalType.Decimal.class::isInstance)
                .map(LogicalType.Decimal.class::cast)
                .map(LogicalType.Decimal::scale)
                .orElseThrow(() -> new IllegalStateException("decimal query on non-decimal column " + col.dot()));
    }

    private static int decimalByteLength(ParquetRecordBatch batch, ColumnPath col) {
        return batch.projectedSchema()
                .find(col)
                .filter(SchemaNode.Primitive.class::isInstance)
                .map(SchemaNode.Primitive.class::cast)
                .map(p -> p.typeLength().orElse(-1))
                .orElse(-1);
    }

    private static BitSet inMask(ParquetRecordBatch batch, ColumnPath col, List<Value> values) {
        BitSet acc = new BitSet(batch.rowCount());
        for (Value v : values) {
            acc.or(compareMask(batch, col, v, ComparisonOperator.EQ));
        }
        return acc;
    }

    private static BitSet spatialMask(
            ParquetRecordBatch batch, Predicate.Spatial spatial, int rowCount, boolean negated) {
        return spatialMask(batch, spatial, rowCount, negated, null);
    }

    private static BitSet spatialMask(
            ParquetRecordBatch batch, Predicate.Spatial spatial, int rowCount, boolean negated, BitSet restriction) {
        ColumnVector vec = vectorOf(batch, spatial.col());
        BitSet out = new BitSet(rowCount);
        if (vec instanceof BinaryVector wkb) {
            BitSet candidates = candidateRows(vec.validity(), restriction);
            BinaryView<Boolean> relation =
                    (backing, offset, length) -> WkbEnvelope.matches(spatial, backing, offset, length);
            for (int r = candidates.nextSetBit(0); r >= 0; r = candidates.nextSetBit(r + 1)) {
                boolean hit = Boolean.TRUE.equals(wkb.read(r, relation));
                if (hit != negated) {
                    out.set(r);
                }
            }
        }
        return out;
    }

    private static BitSet geometryMask(
            ParquetRecordBatch batch, GeometryFilter<?> filter, int rowCount, boolean negated) {
        return geometryMask(batch, filter, rowCount, negated, null);
    }

    private static BitSet geometryMask(
            ParquetRecordBatch batch, GeometryFilter<?> filter, int rowCount, boolean negated, BitSet restriction) {
        ColumnVector vec = vectorOf(batch, filter.column());
        BitSet out = new BitSet(rowCount);
        if (vec instanceof BinaryVector wkb) {
            BitSet candidates = candidateRows(vec.validity(), restriction);
            for (int r = candidates.nextSetBit(0); r >= 0; r = candidates.nextSetBit(r + 1)) {
                MemorySegment seg = wkb.get(r);
                boolean hit = filter.gate(seg).isPresent();
                if (hit != negated) {
                    out.set(r);
                }
            }
        }
        return out;
    }
}
