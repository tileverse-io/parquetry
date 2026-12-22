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

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

import io.tileverse.parquetry.filter.MatchAction;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.UuidConverter;

/**
 * Rewrites a {@link Predicate} into a canonical form expected by the filter pipeline. Applies four structural passes -
 * push {@link Predicate.Not} down to the leaves via De Morgan's laws, rewrite a bare negated {@link Predicate.In} with
 * values into its inequalities, constant-fold {@link Predicate.Always} nodes, and flatten nested {@link Predicate.And}
 * / {@link Predicate.Or} - and offers a separate schema-validation pass that throws {@link ParquetSchemaException} for
 * unknown columns, value/type mismatches, and multi-valued columns compared without a quantifier.
 *
 * <p>The negation of a comparison over a single-valued column follows SQL for null cells: a null cell matches neither a
 * comparison nor its negation.
 */
public final class PredicateNormalizer {

    private PredicateNormalizer() {}

    /**
     * Returns a structurally-normalized copy of {@code p}: {@code Not} pushed to leaves, a bare negated {@code In}
     * rewritten into its inequalities, {@code Always} folded, nested {@code And}/{@code Or} flattened, single-child
     * connectives unwrapped, empty connectives collapsed to {@link Predicate#ALWAYS_TRUE} (for {@code And}) or
     * {@link Predicate#ALWAYS_FALSE} (for {@code Or}).
     */
    public static Predicate normalize(Predicate p) {
        Predicate notAtLeaves = pushDownNot(p);
        Predicate withoutNegatedIn = expandNegatedIn(notAtLeaves);
        return flatten(foldAlways(withoutNegatedIn));
    }

    /**
     * Throws {@link ParquetSchemaException} if {@code p} references a column not in {@code schema}, a group column, a
     * multi-valued column compared without a quantifier, or a value type incompatible with the column's primitive kind
     * and logical type.
     */
    public static void validate(Predicate p, ParquetSchema schema) {
        validate(p, schema, LeafPosition.BARE);
    }

    // S7475 (bare _ in nested record patterns) is informational only - palantirJavaFormat 2.90 cannot
    // parse the bare-underscore form Sonar suggests; see memory feedback-palantir-unnamed-pattern.
    @SuppressWarnings("java:S7475")
    private static void validate(Predicate p, ParquetSchema schema, LeafPosition position) {
        switch (p) {
            case Predicate.Always _ -> {
                /* no columns to check */
            }
            case Predicate.And(List<Predicate> children) -> children.forEach(c -> validate(c, schema, position));
            case Predicate.Or(List<Predicate> children) -> children.forEach(c -> validate(c, schema, position));
            case Predicate.Not(Predicate child) -> validate(child, schema, position);
            case Predicate.Eq(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.NotEq(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.Lt(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.LtEq(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.Gt(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.GtEq(ColumnPath col, Value v) -> checkLeafColumn(col, schema, v, position);
            case Predicate.In(ColumnPath col, List<Value> values) -> {
                SchemaNode.Primitive prim = requireComparableColumn(col, schema, position);
                for (Value v : values) {
                    requireQuantifiableDecimal(col, prim, v, position);
                    requireCompatible(col, prim, v);
                }
            }
            case Predicate.IsNull(ColumnPath col) -> requireComparableColumn(col, schema, position);
            case Predicate.IsNotNull(ColumnPath col) -> requireComparableColumn(col, schema, position);
            case Predicate.Spatial s -> {
                SchemaNode.Primitive prim = requireComparableColumn(s.col(), schema, position);
                if (prim.kind() != PrimitiveKind.BYTE_ARRAY && prim.kind() != PrimitiveKind.FIXED_LEN_BYTE_ARRAY) {
                    throw new ParquetSchemaException("a spatial predicate requires a binary column; got "
                            + s.col().dot() + " of type " + prim.kind());
                }
            }
            case Predicate.GeometryFilterPredicate _ -> {
                /* opaque geometry leaf; column validated by the filter */
            }
            case Predicate.RowIndexExcluded _ -> {
                /* row-position leaf over a synthesized column; no physical column to validate against the schema */
            }
            case Predicate.Quantified(MatchAction _, Predicate leaf) -> validate(leaf, schema, LeafPosition.QUANTIFIED);
            case Predicate.MapValue mapValue -> {
                if (!(schema.find(mapValue.mapColumn()).orElse(null) instanceof SchemaNode.Group)) {
                    throw new ParquetSchemaException("a map-value predicate requires a MAP group; got "
                            + mapValue.mapColumn().dot());
                }
                validate(new Predicate.Eq(mapValue.keyColumn(), mapValue.key()), schema, LeafPosition.QUANTIFIED);
                validate(mapValue.valuePredicate(), schema, LeafPosition.QUANTIFIED);
            }
        }
    }

    /** Convenience: normalize then validate against the schema. Returns the normalized predicate. */
    public static Predicate normalizeAndValidate(Predicate p, ParquetSchema schema) {
        Predicate normalized = normalize(p);
        validate(normalized, schema);
        return normalized;
    }

    private static Predicate pushDownNot(Predicate p) {
        return switch (p) {
            case Predicate.Not(Predicate child) -> negate(pushDownNot(child));
            case Predicate.And(List<Predicate> children) ->
                new Predicate.And(
                        children.stream().map(PredicateNormalizer::pushDownNot).toList());
            case Predicate.Or(List<Predicate> children) ->
                new Predicate.Or(
                        children.stream().map(PredicateNormalizer::pushDownNot).toList());
            case Predicate.Quantified(MatchAction match, Predicate leaf) ->
                new Predicate.Quantified(match, pushDownNot(leaf));
            default -> p;
        };
    }

    /**
     * Returns the logical negation of an already-Not-pushed predicate. For comparison atoms (Eq/Lt/...) returns the
     * complementary operator. For {@code In} and the spatial relations - which have no simple leaf complement - wraps
     * in a {@code Not}. The pipeline keeps the negated spatial relations as outer negations, and
     * {@link #expandNegatedIn} rewrites a bare negated {@code In} with values.
     */
    private static Predicate negate(Predicate p) {
        return switch (p) {
            case Predicate.Always(boolean value) -> new Predicate.Always(!value);
            case Predicate.And(List<Predicate> children) ->
                new Predicate.Or(
                        children.stream().map(PredicateNormalizer::negate).toList());
            case Predicate.Or(List<Predicate> children) ->
                new Predicate.And(
                        children.stream().map(PredicateNormalizer::negate).toList());
            case Predicate.Not(Predicate child) -> child;
            case Predicate.Eq(ColumnPath col, Value v) -> new Predicate.NotEq(col, v);
            case Predicate.NotEq(ColumnPath col, Value v) -> new Predicate.Eq(col, v);
            case Predicate.Lt(ColumnPath col, Value v) -> new Predicate.GtEq(col, v);
            case Predicate.LtEq(ColumnPath col, Value v) -> new Predicate.Gt(col, v);
            case Predicate.Gt(ColumnPath col, Value v) -> new Predicate.LtEq(col, v);
            case Predicate.GtEq(ColumnPath col, Value v) -> new Predicate.Lt(col, v);
            case Predicate.IsNull(ColumnPath col) -> new Predicate.IsNotNull(col);
            case Predicate.IsNotNull(ColumnPath col) -> new Predicate.IsNull(col);
            case Predicate.In _ -> new Predicate.Not(p);
            case Predicate.Spatial _ -> new Predicate.Not(p);
            case Predicate.GeometryFilterPredicate _ -> new Predicate.Not(p);
            case Predicate.RowIndexExcluded _ -> new Predicate.Not(p);
            case Predicate.Quantified(MatchAction match, Predicate leaf) -> negateQuantified(match, leaf, p);
            case Predicate.MapValue _ -> new Predicate.Not(p);
        };
    }

    /**
     * Negates a quantified comparison over a repeated leaf via De Morgan over the quantifier: {@code not (ANY e: P)} is
     * {@code ALL e: not P} and {@code not (ALL e: P)} is {@code ANY e: not P}. An exactly-one quantifier has no single
     * complementary {@link MatchAction} (its negation is zero or two-or-more), and a leaf with no clean operator
     * complement (In/Spatial/GeometryFilter) would nest a {@code Not} inside the quantifier; both keep the whole
     * quantifier wrapped in {@code Not} for record-level evaluation.
     */
    private static Predicate negateQuantified(MatchAction match, Predicate leaf, Predicate original) {
        if (match == MatchAction.ONE) {
            return new Predicate.Not(original);
        }
        Predicate negatedLeaf = negate(leaf);
        if (negatedLeaf instanceof Predicate.Not) {
            return new Predicate.Not(original);
        }
        MatchAction flipped = match == MatchAction.ANY ? MatchAction.ALL : MatchAction.ANY;
        return new Predicate.Quantified(flipped, negatedLeaf);
    }

    /**
     * Rewrites a bare {@code NOT IN}, one outside a quantifier, into the conjunction of its inequalities. A null cell
     * differs from no value, as in SQL: {@code x NOT IN (a, b)} reads as {@code x <> a AND x <> b} and matches no null
     * cell. The negation of an empty list stays as it is: there is no value to differ from, and it matches each row.
     *
     * <p>A negated list under a quantifier stays as it is too: the quantifier tests the non-null elements one by one.
     */
    private static Predicate expandNegatedIn(Predicate p) {
        return switch (p) {
            case Predicate.Not(Predicate.In(ColumnPath col, List<Value> values))
            when !values.isEmpty() -> differsFromEach(col, values);
            case Predicate.And(List<Predicate> children) ->
                new Predicate.And(children.stream()
                        .map(PredicateNormalizer::expandNegatedIn)
                        .toList());
            case Predicate.Or(List<Predicate> children) ->
                new Predicate.Or(children.stream()
                        .map(PredicateNormalizer::expandNegatedIn)
                        .toList());
            default -> p;
        };
    }

    private static Predicate differsFromEach(ColumnPath col, List<Value> values) {
        List<Predicate> inequalities = new ArrayList<>(values.size());
        for (Value value : values) {
            inequalities.add(new Predicate.NotEq(col, value));
        }
        return new Predicate.And(inequalities);
    }

    private static Predicate foldAlways(Predicate p) {
        return switch (p) {
            case Predicate.Not(Predicate inner) -> {
                Predicate folded = foldAlways(inner);
                yield folded instanceof Predicate.Always(boolean value)
                        ? new Predicate.Always(!value)
                        : new Predicate.Not(folded);
            }
            case Predicate.And(List<Predicate> children) -> foldConnective(children, true);
            case Predicate.Or(List<Predicate> children) -> foldConnective(children, false);
            default -> p;
        };
    }

    private static Predicate foldConnective(List<Predicate> children, boolean isAnd) {
        List<Predicate> kept = new ArrayList<>(children.size());
        for (Predicate raw : children) {
            Predicate folded = foldAlways(raw);
            if (folded instanceof Predicate.Always(boolean value)) {
                if (value != isAnd) {
                    return new Predicate.Always(!isAnd);
                }
            } else {
                kept.add(folded);
            }
        }
        return reduceConnective(kept, isAnd);
    }

    private static Predicate reduceConnective(List<Predicate> kept, boolean isAnd) {
        return switch (kept.size()) {
            case 0 -> new Predicate.Always(isAnd);
            case 1 -> kept.get(0);
            default -> isAnd ? new Predicate.And(kept) : new Predicate.Or(kept);
        };
    }

    private static Predicate flatten(Predicate p) {
        return switch (p) {
            case Predicate.And(List<Predicate> children) -> flattenConnective(children, true);
            case Predicate.Or(List<Predicate> children) -> flattenConnective(children, false);
            case Predicate.Not(Predicate child) -> new Predicate.Not(flatten(child));
            default -> p;
        };
    }

    private static Predicate flattenConnective(List<Predicate> children, boolean isAnd) {
        List<Predicate> flat = new ArrayList<>(children.size());
        for (Predicate raw : children) {
            Predicate inner = flatten(raw);
            if (isAnd && inner instanceof Predicate.And(List<Predicate> nested)) {
                flat.addAll(nested);
            } else if (!isAnd && inner instanceof Predicate.Or(List<Predicate> nested)) {
                flat.addAll(nested);
            } else {
                flat.add(inner);
            }
        }
        return reduceConnective(flat, isAnd);
    }

    private static void checkLeafColumn(ColumnPath path, ParquetSchema schema, Value v, LeafPosition position) {
        SchemaNode.Primitive prim = requireComparableColumn(path, schema, position);
        requireQuantifiableDecimal(path, prim, v, position);
        requireCompatible(path, prim, v);
    }

    /** The primitive column at {@code path}, rejecting a multi-valued column outside a quantifier. */
    private static SchemaNode.Primitive requireComparableColumn(
            ColumnPath path, ParquetSchema schema, LeafPosition position) {
        SchemaNode.Primitive prim = requirePrimitive(path, schema);
        if (position == LeafPosition.BARE) {
            requireSingleValued(path, schema);
        }
        return prim;
    }

    private static void requireSingleValued(ColumnPath path, ParquetSchema schema) {
        if (schema.maxLevels(path).maxRepetitionLevel() > 0) {
            throw new ParquetSchemaException("Column " + path.dot()
                    + " is multi-valued (repeated, or nested under a repeated group); a bare comparison has no single"
                    + " truth value over its elements. Wrap it in Predicate.Quantified with a MatchAction (ANY, ALL,"
                    + " ONE).");
        }
    }

    private static SchemaNode.Primitive requirePrimitive(ColumnPath path, ParquetSchema schema) {
        SchemaNode f = schema.find(path)
                .orElseThrow(() ->
                        new ParquetSchemaException("Column " + path.dot() + " is not defined in the file schema"));
        if (!(f instanceof SchemaNode.Primitive p)) {
            throw new ParquetSchemaException("Column " + path.dot() + " is a group, not a primitive column");
        }
        return p;
    }

    /**
     * Rejects a decimal comparison under a quantifier, whatever the column's encoding. The per-cell comparison behind
     * {@link Predicate.Quantified} sees one boxed cell with no access to the column scale: an integer-backed decimal
     * reaches it as a bare unscaled integer and a fixed-length decimal as raw bytes, and no comparison is defined
     * between either shape and a decimal query. Without this rejection the undefined comparison reports every cell as
     * equal to the query, and the quantifier answers from that: an equality would match every row and an inequality
     * none.
     */
    private static void requireQuantifiableDecimal(
            ColumnPath path, SchemaNode.Primitive prim, Value v, LeafPosition position) {
        if (position != LeafPosition.QUANTIFIED) {
            return;
        }
        if (!(v instanceof Value.DecimalVal) || !isDecimalColumn(prim)) {
            return;
        }
        throw new ParquetSchemaException("Column " + path.dot()
                + " is a decimal; a decimal comparison under Predicate.Quantified has no access to the column scale"
                + " and cannot be evaluated per element");
    }

    private static void requireCompatible(ColumnPath path, SchemaNode.Primitive prim, Value v) {
        if (!isCompatible(prim, v)) {
            throw new ParquetSchemaException("Value of type " + v.getClass().getSimpleName()
                    + " is not compatible with column " + path.dot() + " of type " + prim.kind()
                    + annotationSuffix(prim));
        }
    }

    /** The column's logical type as a message fragment, empty when the column has no annotation. */
    private static String annotationSuffix(SchemaNode.Primitive prim) {
        return prim.logicalType()
                .map(logicalType -> " annotated " + logicalType)
                .orElse("");
    }

    // S7475 (bare _ in nested record patterns) is informational only - palantirJavaFormat 2.90 cannot
    // parse the bare-underscore form Sonar suggests; see memory feedback-palantir-unnamed-pattern.
    @SuppressWarnings("java:S7475")
    private static boolean isCompatible(SchemaNode.Primitive prim, Value v) {
        // An integer-backed decimal cell holds an unscaled value and its statistics decode as decimals; a plain
        // integer or date query would compare against the unscaled cells at record level while the pruning tiers
        // see decimal bounds, and the two would disagree. Only a decimal query reads such a column correctly.
        if (isIntegerBackedDecimal(prim)) {
            return v instanceof Value.DecimalVal;
        }
        PrimitiveKind kind = prim.kind();
        return switch (v) {
            case Value.BoolVal _ -> kind == PrimitiveKind.BOOLEAN;
            // Int and long widen to each other. Iceberg's int-to-long type promotion types a field as long while the
            // data file still stores it as INT32; a long-valued predicate must therefore reach an INT32 column (and
            // vice versa). An int always fits in a long, hence the widening is exact and lossless.
            case Value.IntVal _ -> kind == PrimitiveKind.INT32 || kind == PrimitiveKind.INT64;
            case Value.LongVal _ -> kind == PrimitiveKind.INT64 || kind == PrimitiveKind.INT32;
            // Float and double widen to each other. A double-valued query against a FLOAT column is how the spatial
            // covering rewrite reaches a GeoParquet file whose bbox columns are float32 (GDAL's default); the promotion
            // is exact and the comparison stays conservative.
            case Value.FloatVal _ -> kind == PrimitiveKind.FLOAT || kind == PrimitiveKind.DOUBLE;
            case Value.DoubleVal _ -> kind == PrimitiveKind.DOUBLE || kind == PrimitiveKind.FLOAT;
            case Value.StringVal _ -> kind == PrimitiveKind.BYTE_ARRAY;
            case Value.BinaryVal _ -> kind == PrimitiveKind.BYTE_ARRAY || kind == PrimitiveKind.FIXED_LEN_BYTE_ARRAY;
            case Value.DateVal _ -> kind == PrimitiveKind.INT32;
            case Value.TimestampVal(LocalDateTime value, boolean _) -> timestampCompatible(prim, value);
            case Value.UuidVal _ ->
                kind == PrimitiveKind.FIXED_LEN_BYTE_ARRAY && prim.typeLength().orElse(-1) == UuidConverter.BYTES;
            case Value.DecimalVal _ -> isDecimalColumn(prim);
            case Value.TimeVal(LocalTime value) -> timeCompatible(prim, value);
        };
    }

    /**
     * Whether {@code prim} holds decimal cells that the reader can compare numerically: an INT32 or INT64 column holds
     * the unscaled value as a plain integer (how Iceberg stores a decimal of up to eighteen digits), and a fixed-length
     * binary column holds it as signed big-endian bytes. A BYTE_ARRAY decimal, which Parquet permits, has no decode
     * path here and stays rejected.
     */
    private static boolean isDecimalColumn(SchemaNode.Primitive prim) {
        return isIntegerBackedDecimal(prim) || isFixedLengthDecimal(prim);
    }

    /** Whether {@code prim} holds a decimal as the unscaled integer of an INT32 or INT64 cell. */
    private static boolean isIntegerBackedDecimal(SchemaNode.Primitive prim) {
        boolean integerKind = prim.kind() == PrimitiveKind.INT32 || prim.kind() == PrimitiveKind.INT64;
        return integerKind && hasDecimalAnnotation(prim);
    }

    /** Whether {@code prim} holds a decimal as the signed big-endian bytes of a fixed-length cell. */
    private static boolean isFixedLengthDecimal(SchemaNode.Primitive prim) {
        return prim.kind() == PrimitiveKind.FIXED_LEN_BYTE_ARRAY && hasDecimalAnnotation(prim);
    }

    private static boolean hasDecimalAnnotation(SchemaNode.Primitive prim) {
        return prim.logicalType().orElse(null) instanceof LogicalType.Decimal;
    }

    // S7475: palantirJavaFormat 2.90 cannot parse bare _ in nested record patterns; see memory
    // feedback-palantir-unnamed-pattern.
    @SuppressWarnings("java:S7475")
    private static boolean timestampCompatible(SchemaNode.Primitive prim, LocalDateTime value) {
        // INT96 is the legacy nanosecond timestamp encoding used by older writers; it has no logical-type
        // annotation, which is why the check below would miss it.
        if (prim.kind() == PrimitiveKind.INT96) {
            return true;
        }
        // A temporal predicate finer than the column unit is rejected: record-level evaluation truncates
        // the predicate to the column unit while STATS and COLUMN_INDEX compare it at full precision; the
        // tiers would then disagree and prune incorrectly.
        return prim.kind() == PrimitiveKind.INT64
                && prim.logicalType().orElse(null)
                        instanceof LogicalType.Timestamp(boolean _, LogicalType.TimeUnit unit)
                && TemporalValues.fitsUnit(value.getNano(), unit);
    }

    // S7475: palantirJavaFormat 2.90 cannot parse bare _ in nested record patterns; see memory
    // feedback-palantir-unnamed-pattern.
    @SuppressWarnings("java:S7475")
    private static boolean timeCompatible(SchemaNode.Primitive prim, LocalTime value) {
        // A temporal predicate finer than the column unit is rejected: record-level evaluation truncates
        // the predicate to the column unit while STATS and COLUMN_INDEX compare it at full precision; the
        // tiers would then disagree and prune incorrectly.
        return prim.kind() == PrimitiveKind.INT64
                && prim.logicalType().orElse(null) instanceof LogicalType.Time(boolean _, LogicalType.TimeUnit unit)
                && TemporalValues.fitsUnit(value.toNanoOfDay(), unit);
    }

    /**
     * Where a scalar comparison sits in the predicate tree. A comparison over a multi-valued column aggregates its
     * elements through a {@link MatchAction}, which only {@link #QUANTIFIED} supplies; a {@link #BARE} comparison
     * therefore requires a single-valued column. Connectives pass their own position down to their children.
     */
    private enum LeafPosition {
        BARE,
        QUANTIFIED
    }
}
