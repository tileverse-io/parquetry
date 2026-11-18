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
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;
import java.util.UUID;

import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.internal.filter.TemporalValues;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.GroupKind;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.UuidConverter;

/**
 * Builds a {@link ColumnVector} whose every row holds the same {@link Value} - the materialized form of a constant
 * output column (e.g. a Hive partition value present only in the file path). The vector is heap-backed; binary values
 * share one backing segment, and a uuid or decimal constant is a fixed-width vector of its byte form (a timestamp
 * constant is materialized at microsecond precision).
 *
 * <p>It also builds the entries of an all-null column of any type, described by a schema node.
 */
public final class ConstantVectors {

    private static final String VARIANT_METADATA = "metadata";
    private static final String VARIANT_VALUE = "value";
    private static final String VARIANT_TYPED_VALUE = "typed_value";

    private ConstantVectors() {}

    /**
     * A length-{@code rowCount} vector with {@code value} in every row.
     *
     * @throws IllegalArgumentException for a date beyond the days of INT32, the range of a DATE column
     */
    public static ColumnVector of(Value value, int rowCount) {
        Validity validity = Validity.allValid(rowCount);
        return switch (value) {
            case Value.IntVal(int v) -> IntVector.materialized(filled(v, rowCount), validity);
            case Value.LongVal(long v) -> LongVector.materialized(filled(v, rowCount), validity);
            case Value.DoubleVal(double v) -> DoubleVector.materialized(filled(v, rowCount), validity);
            case Value.FloatVal(float v) -> FloatVector.materialized(filledFloat(v, rowCount), validity);
            case Value.BoolVal(boolean v) -> BooleanVector.materialized(filled(v, rowCount), validity);
            case Value.DateVal(LocalDate date) -> IntVector.materialized(filled(epochDay(date), rowCount), validity);
            case Value.StringVal(String text) -> binary(text.getBytes(StandardCharsets.UTF_8), rowCount, validity);
            case Value.UuidVal(UUID uuid) -> fixed(UuidConverter.toBytes(uuid), rowCount, validity);
            case Value.DecimalVal(BigDecimal decimal) ->
                fixed(decimal.unscaledValue().toByteArray(), rowCount, validity);
            case Value.TimeVal(LocalTime time) ->
                LongVector.materialized(filled(time.toNanoOfDay() / 1_000L, rowCount), validity);
            case Value.TimestampVal(LocalDateTime timestamp, boolean _) ->
                LongVector.materialized(filled(epochMicros(timestamp), rowCount), validity);
            case Value.BinaryVal(MemorySegment bytes) ->
                binary(bytes.toArray(ValueLayout.JAVA_BYTE), rowCount, validity);
        };
    }

    /**
     * A length-{@code rowCount} vector with every row null; {@code typeOf} fixes the vector kind. Builds an all-null
     * constant column for null-column injection (a field absent from a file under schema evolution, or a typed-null
     * partition). Reached through an {@link io.tileverse.parquetry.filter.Projection.Column.Null} output column; no
     * catalog path emits one yet (the Iceberg field-id read is the first). A uuid column is null-filled at the same
     * fixed width a file-read uuid column has, keeping one physical shape per column across the batches of a scan.
     */
    public static ColumnVector ofNull(Value typeOf, int rowCount) {
        Validity allNull = Validity.of(new BitSet(), rowCount);
        return switch (typeOf) {
            case Value.IntVal _ -> IntVector.materialized(new int[rowCount], allNull);
            case Value.LongVal _ -> LongVector.materialized(new long[rowCount], allNull);
            case Value.DoubleVal _ -> DoubleVector.materialized(new double[rowCount], allNull);
            case Value.FloatVal _ -> FloatVector.materialized(new float[rowCount], allNull);
            case Value.BoolVal _ -> BooleanVector.materialized(new boolean[rowCount], allNull);
            case Value.DateVal _ -> IntVector.materialized(new int[rowCount], allNull);
            case Value.StringVal _ -> binary(new byte[0], rowCount, allNull);
            case Value.UuidVal _ ->
                FixedLenBinaryVector.materialized(new MemorySegment[rowCount], UuidConverter.BYTES, allNull);
            case Value.DecimalVal _ -> binary(new byte[0], rowCount, allNull);
            case Value.TimeVal _ -> LongVector.materialized(new long[rowCount], allNull);
            case Value.BinaryVal _ -> binary(new byte[0], rowCount, allNull);
            case Value.TimestampVal _ -> LongVector.materialized(new long[rowCount], allNull);
        };
    }

    /**
     * The batch entries of an all-null column named {@code name} with the type of {@code type}, keyed by full path. The
     * entries have the shape of a decoded column. A primitive is one vector of the class of its physical kind. A struct
     * is a {@link StructVector} at {@code name} plus its row-aligned leaves at their full paths. A list or a map is its
     * wrapper alone, with zero offsets and no elements. An unshredded Variant is a {@link VariantVector} plus its two
     * leaves. Rows are null at the top level.
     *
     * @throws UnsupportedOperationException for a shredded Variant type, at any depth
     */
    static Map<ColumnPath, ColumnVector> ofNull(ColumnPath name, SchemaNode type, int rowCount) {
        Map<ColumnPath, ColumnVector> entries = new HashMap<>();
        ColumnVector column = nullVector(type, name, rowCount, entries);
        entries.put(name, column);
        return entries;
    }

    /**
     * Whether an all-null column of {@code type} can be built, as a read does for a column missing from a file. A
     * shredded Variant, at any depth, has no all-null form.
     */
    public static boolean hasNullForm(SchemaNode type) {
        return switch (type) {
            case SchemaNode.Primitive _ -> true;
            case SchemaNode.Group group -> groupHasNullForm(group);
        };
    }

    private static boolean groupHasNullForm(SchemaNode.Group group) {
        if (GroupKind.of(group) == GroupKind.VARIANT) {
            return !isShredded(group);
        }
        for (SchemaNode child : group.children()) {
            if (!hasNullForm(child)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The all-null vector of {@code node} over {@code rowCount} rows. The leaves at row granularity below it go to
     * {@code rowLeaves}, because a decoded batch keeps them addressable at their full paths.
     */
    private static ColumnVector nullVector(
            SchemaNode node, ColumnPath path, int rowCount, Map<ColumnPath, ColumnVector> rowLeaves) {
        return switch (node) {
            case SchemaNode.Primitive leaf -> nullLeaf(leaf, rowCount);
            case SchemaNode.Group group -> nullGroup(group, path, rowCount, rowLeaves);
        };
    }

    private static ColumnVector nullLeaf(SchemaNode.Primitive leaf, int rowCount) {
        Validity allNull = allNull(rowCount);
        return switch (leaf.kind()) {
            case BOOLEAN -> BooleanVector.materialized(new boolean[rowCount], allNull);
            case INT32 -> IntVector.materialized(new int[rowCount], allNull);
            case INT64 -> LongVector.materialized(new long[rowCount], allNull);
            case INT96 -> Int96Vector.materialized(new MemorySegment[rowCount], allNull);
            case FLOAT -> FloatVector.materialized(new float[rowCount], allNull);
            case DOUBLE -> DoubleVector.materialized(new double[rowCount], allNull);
            case BYTE_ARRAY -> nullBinary(rowCount);
            case FIXED_LEN_BYTE_ARRAY -> {
                int byteWidth = leaf.typeLength().orElseThrow();
                yield FixedLenBinaryVector.materialized(new MemorySegment[rowCount], byteWidth, allNull);
            }
        };
    }

    private static ColumnVector nullGroup(
            SchemaNode.Group group, ColumnPath path, int rowCount, Map<ColumnPath, ColumnVector> rowLeaves) {
        return switch (GroupKind.of(group)) {
            case STRUCT -> nullStruct(group, path, rowCount, rowLeaves);
            case LIST -> nullList(group, path, rowCount);
            case MAP -> nullMap(group, path, rowCount);
            case VARIANT -> nullVariant(group, path, rowCount, rowLeaves);
        };
    }

    private static StructVector nullStruct(
            SchemaNode.Group struct, ColumnPath path, int rowCount, Map<ColumnPath, ColumnVector> rowLeaves) {
        Map<ColumnPath, ColumnVector> children = new LinkedHashMap<>();
        for (SchemaNode child : struct.children()) {
            ColumnPath childPath = childPath(path, child.name());
            ColumnVector vector = nullVector(child, childPath, rowCount, rowLeaves);
            children.put(ColumnPath.of(child.name()), vector);
            if (child instanceof SchemaNode.Primitive) {
                rowLeaves.put(childPath, vector);
            }
        }
        return new StructVector(children, allNull(rowCount), rowCount);
    }

    /**
     * A list of no elements in each row. The element is the child of the repeated group, or the repeated primitive of a
     * two-level list.
     */
    private static ListVector nullList(SchemaNode.Group list, ColumnPath path, int rowCount) {
        ColumnVector elements =
                switch (list.children().get(0)) {
                    case SchemaNode.Group repeated ->
                        noElements(repeated.children().get(0), childPath(path, repeated.name()));
                    case SchemaNode.Primitive repeated -> noElements(repeated, path);
                };
        return new ListVector(new int[rowCount + 1], elements, allNull(rowCount), rowCount);
    }

    private static MapVector nullMap(SchemaNode.Group map, ColumnPath path, int rowCount) {
        SchemaNode.Group keyValue = (SchemaNode.Group) map.children().get(0);
        ColumnPath keyValuePath = childPath(path, keyValue.name());
        ColumnVector keys = noElements(keyValue.children().get(0), keyValuePath);
        ColumnVector values = noElements(keyValue.children().get(1), keyValuePath);
        return new MapVector(new int[rowCount + 1], keys, values, allNull(rowCount), rowCount);
    }

    /**
     * A vector of zero elements of type {@code element}. The leaves found below it are dropped: a decoded batch hides
     * the leaves below a list or a map, because they count elements instead of rows.
     */
    private static ColumnVector noElements(SchemaNode element, ColumnPath parentPath) {
        Map<ColumnPath, ColumnVector> hiddenLeaves = new HashMap<>();
        return nullVector(element, childPath(parentPath, element.name()), 0, hiddenLeaves);
    }

    /**
     * An all-null unshredded Variant. A shredded Variant is rejected: its vector holds typed inputs built from the
     * shredded schema, and no all-null form of them exists.
     */
    private static VariantVector nullVariant(
            SchemaNode.Group variant, ColumnPath path, int rowCount, Map<ColumnPath, ColumnVector> rowLeaves) {
        if (isShredded(variant)) {
            throw new UnsupportedOperationException(
                    "an all-null column of a shredded Variant type is not supported: " + path.dot());
        }
        BinaryVector metadata = nullBinary(rowCount);
        BinaryVector value = nullBinary(rowCount);
        rowLeaves.put(childPath(path, VARIANT_METADATA), metadata);
        rowLeaves.put(childPath(path, VARIANT_VALUE), value);
        return new VariantVector(metadata, value, allNull(rowCount), rowCount);
    }

    private static boolean isShredded(SchemaNode.Group variant) {
        for (SchemaNode child : variant.children()) {
            if (child.name().equals(VARIANT_TYPED_VALUE)) {
                return true;
            }
        }
        return false;
    }

    private static BinaryVector nullBinary(int rowCount) {
        return BinaryVector.materialized(new MemorySegment[rowCount], allNull(rowCount));
    }

    private static Validity allNull(int rowCount) {
        return Validity.of(new BitSet(), rowCount);
    }

    private static ColumnPath childPath(ColumnPath parent, String childName) {
        return ColumnPath.parse(parent.dot() + "." + childName);
    }

    private static int[] filled(int value, int rowCount) {
        int[] values = new int[rowCount];
        Arrays.fill(values, value);
        return values;
    }

    private static long[] filled(long value, int rowCount) {
        long[] values = new long[rowCount];
        Arrays.fill(values, value);
        return values;
    }

    private static double[] filled(double value, int rowCount) {
        double[] values = new double[rowCount];
        Arrays.fill(values, value);
        return values;
    }

    private static float[] filledFloat(float value, int rowCount) {
        float[] values = new float[rowCount];
        Arrays.fill(values, value);
        return values;
    }

    private static boolean[] filled(boolean value, int rowCount) {
        boolean[] values = new boolean[rowCount];
        Arrays.fill(values, value);
        return values;
    }

    private static BinaryVector binary(byte[] bytes, int rowCount, Validity validity) {
        MemorySegment segment = MemorySegment.ofArray(bytes.clone());
        MemorySegment[] rows = new MemorySegment[rowCount];
        Arrays.fill(rows, segment);
        return BinaryVector.materialized(rows, validity);
    }

    /** A decimal or uuid constant keeps its fixed width: a uuid cell is only readable from a 16-byte fixed vector. */
    private static FixedLenBinaryVector fixed(byte[] bytes, int rowCount, Validity validity) {
        MemorySegment value = MemorySegment.ofArray(bytes.clone());
        MemorySegment[] rows = new MemorySegment[rowCount];
        Arrays.fill(rows, value);
        return FixedLenBinaryVector.materialized(rows, bytes.length, validity);
    }

    /**
     * The days since the epoch stored by a DATE column.
     *
     * @throws IllegalArgumentException when {@code date} lies beyond the days of INT32
     */
    private static int epochDay(LocalDate date) {
        OptionalInt stored = TemporalValues.toEpochDayIfInRange(date);
        if (stored.isEmpty()) {
            throw new IllegalArgumentException("a DATE column holds the days of INT32, " + date + " lies beyond them");
        }
        return stored.getAsInt();
    }

    /** Microseconds since the epoch, exact before 1970 because the sub-second part is added, never subtracted. */
    private static long epochMicros(LocalDateTime timestamp) {
        long seconds = timestamp.toEpochSecond(ZoneOffset.UTC);
        return seconds * 1_000_000L + timestamp.getNano() / 1_000L;
    }
}
