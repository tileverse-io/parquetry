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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.SequencedSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

class OutputBatchesTest {

    private static final ColumnPath X = ColumnPath.of("x");

    @Test
    void producesAnAllNullColumn() {
        DefaultParquetRecordBatch base = sourceBatch();
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(
                new Projection.Column.Physical(ColumnPath.of("count"), ColumnPath.of("n")),
                new Projection.Column.Null(ColumnPath.of("label"), new Value.StringVal(""))));
        Projection.Of of = (Projection.Of) Projection.of(columns);

        ParquetRecordBatch produced =
                OutputBatches.produce(base, of, OutputBatches.producedSchema(base.projectedSchema(), of));

        assertThat(produced.projectedSchema().leafColumns())
                .containsExactly(ColumnPath.of("count"), ColumnPath.of("label"));
        ColumnVector label = produced.columns().get(ColumnPath.of("label"));
        assertThat(label.isNull(0)).isTrue();
        assertThat(label.isNull(1)).isTrue();
    }

    @Test
    void producesIntoProduceOrderWithConstantAndWidening() {
        DefaultParquetRecordBatch base = sourceBatch();
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(
                new Projection.Column.Physical(ColumnPath.of("count"), ColumnPath.of("n")),
                new Projection.Column.Constant(ColumnPath.of("label"), new Value.StringVal("x")),
                new Projection.Column.Promoted(ColumnPath.of("big"), ColumnPath.of("n"), PrimitiveKind.INT64)));
        Projection.Of of = (Projection.Of) Projection.of(columns);

        ParquetSchema producedSchema = OutputBatches.producedSchema(base.projectedSchema(), of);
        ParquetRecordBatch produced = OutputBatches.produce(base, of, producedSchema);

        assertThat(produced.projectedSchema().leafColumns())
                .containsExactly(ColumnPath.of("count"), ColumnPath.of("label"), ColumnPath.of("big"));
        assertThat(produced.columns().get(ColumnPath.of("count")))
                .isSameAs(base.columns().get(ColumnPath.of("n")));
        assertThat(((LongVector) produced.columns().get(ColumnPath.of("big"))).getLong(0))
                .isEqualTo(10L);
        assertThat(produced.rowCount()).isEqualTo(2);
    }

    @Test
    void producesARowPositionColumnFromTheSynthesizedVector() {
        DefaultParquetRecordBatch base = sourceBatchWithRowPosition();
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(
                new Projection.Column.Physical(ColumnPath.of("count"), ColumnPath.of("n")),
                new Projection.Column.RowPosition(ColumnPath.of("_pos"), 0L)));
        Projection.Of of = (Projection.Of) Projection.of(columns);

        ParquetSchema producedSchema = OutputBatches.producedSchema(base.projectedSchema(), of);
        ParquetRecordBatch produced = OutputBatches.produce(base, of, producedSchema);

        assertThat(produced.projectedSchema().leafColumns())
                .containsExactly(ColumnPath.of("count"), ColumnPath.of("_pos"));
        SchemaNode.Primitive posLeaf = (SchemaNode.Primitive)
                produced.projectedSchema().find(ColumnPath.of("_pos")).orElseThrow();
        assertThat(posLeaf.kind()).isEqualTo(PrimitiveKind.INT64);
        assertThat(posLeaf.repetition()).isEqualTo(Repetition.REQUIRED);
        LongVector pos = (LongVector) produced.columns().get(ColumnPath.of("_pos"));
        assertThat(pos.getLong(0)).isEqualTo(1000L);
        assertThat(pos.getLong(1)).isEqualTo(1001L);
    }

    @Test
    void selectSubsetsAndReordersByName() {
        DefaultParquetRecordBatch base = sourceBatch();

        ParquetRecordBatch selected = OutputBatches.select(base, List.of(ColumnPath.of("n"), ColumnPath.of("id")));

        assertThat(selected.projectedSchema().leafColumns()).containsExactly(ColumnPath.of("n"), ColumnPath.of("id"));
        assertThat(selected.columns().get(ColumnPath.of("n")))
                .isSameAs(base.columns().get(ColumnPath.of("n")));
    }

    @Test
    void selectRejectsAnUnknownName() {
        DefaultParquetRecordBatch base = sourceBatch();

        List<ColumnPath> unknown = List.of(ColumnPath.of("missing"));

        assertThatThrownBy(() -> OutputBatches.select(base, unknown))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not produced");
    }

    @Test
    void closingProducedClosesBase() {
        DefaultParquetRecordBatch base = sourceBatch();
        AtomicBoolean baseClosed = new AtomicBoolean(false);
        base.attachReleaseAction(() -> baseClosed.set(true));
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(
                List.of(new Projection.Column.Physical(ColumnPath.of("count"), ColumnPath.of("n"))));
        Projection.Of of = (Projection.Of) Projection.of(columns);

        ParquetRecordBatch produced =
                OutputBatches.produce(base, of, OutputBatches.producedSchema(base.projectedSchema(), of));

        produced.close();

        assertThat(baseClosed).isTrue();
    }

    @Test
    void producesGroupPassThrough() {
        DefaultParquetRecordBatch base = structBatch();
        Projection.Of of = withConstant(new Projection.Column.Physical(ColumnPath.of("s"), ColumnPath.of("s")));

        ParquetRecordBatch produced =
                OutputBatches.produce(base, of, OutputBatches.producedSchema(base.projectedSchema(), of));

        SchemaNode.Group structNode = (SchemaNode.Group) topLevel(produced, 0);
        assertThat(structNode.name()).isEqualTo("s");
        assertThat(structNode.children()).extracting(SchemaNode::name).containsExactly("a", "b");
        assertThat(topLevel(produced, 1).name()).isEqualTo("k");
        assertThat(produced.columns().get(ColumnPath.of("s")))
                .isSameAs(base.columns().get(ColumnPath.of("s")));
        assertThat(produced.columns())
                .containsKeys(ColumnPath.of("s", "a"), ColumnPath.of("s", "b"), ColumnPath.of("k"));
        assertThat(produced.materialize(1).readStruct(ColumnPath.of("s")).getInt(ColumnPath.of("b")))
                .isEqualTo(20);
    }

    @Test
    void producesNestedLeafPassThrough() {
        DefaultParquetRecordBatch base = structBatch();
        Projection.Of of =
                withConstant(new Projection.Column.Physical(ColumnPath.of("s", "b"), ColumnPath.of("s", "b")));

        ParquetSchema producedSchema = OutputBatches.producedSchema(base.projectedSchema(), of);
        ParquetRecordBatch produced = OutputBatches.produce(base, of, producedSchema);

        SchemaNode.Group structNode =
                (SchemaNode.Group) producedSchema.root().children().get(0);
        assertThat(structNode.name()).isEqualTo("s");
        assertThat(structNode.children()).extracting(SchemaNode::name).containsExactly("b");
        assertThat(producedSchema.leafColumns()).containsExactly(ColumnPath.of("s", "b"), ColumnPath.of("k"));
        assertThat(produced.columns())
                .containsOnlyKeys(ColumnPath.of("s"), ColumnPath.of("s", "b"), ColumnPath.of("k"));
        assertThat(produced.materialize(1).readStruct(ColumnPath.of("s")).getInt(ColumnPath.of("b")))
                .isEqualTo(20);
    }

    @Test
    void selectKeepsGroupColumn() {
        DefaultParquetRecordBatch base = structBatch();

        ParquetRecordBatch selected = OutputBatches.select(base, List.of(ColumnPath.of("s")));

        SchemaNode.Group structNode = (SchemaNode.Group) topLevel(selected, 0);
        assertThat(structNode.children()).extracting(SchemaNode::name).containsExactly("a", "b");
        assertThat(selected.projectedSchema().root().children()).hasSize(1);
        assertThat(selected.columns().get(ColumnPath.of("s")))
                .isSameAs(base.columns().get(ColumnPath.of("s")));
        assertThat(selected.columns())
                .containsOnlyKeys(ColumnPath.of("s"), ColumnPath.of("s", "a"), ColumnPath.of("s", "b"));
    }

    @Test
    void rejectsConstantNamedAsGroup() {
        DefaultParquetRecordBatch base = structBatch();
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(
                new Projection.Column.Constant(ColumnPath.of("s"), new Value.IntVal(7)),
                new Projection.Column.Physical(ColumnPath.of("s", "a"), ColumnPath.of("s", "a"))));
        Projection.Of of = (Projection.Of) Projection.of(columns);
        ParquetSchema sourceSchema = base.projectedSchema();

        assertThatThrownBy(() -> OutputBatches.producedSchema(sourceSchema, of))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate output column name");
    }

    @Test
    void rejectsUndecodedPassThrough() {
        DefaultParquetRecordBatch structs = structBatch();
        Projection.Of of = withConstant(new Projection.Column.Physical(ColumnPath.of("s"), ColumnPath.of("s")));
        ParquetSchema producedSchema = OutputBatches.producedSchema(structs.projectedSchema(), of);
        DefaultParquetRecordBatch withoutStruct = sourceBatch();

        assertThatThrownBy(() -> OutputBatches.produce(withoutStruct, of, producedSchema))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not decoded: s");
    }

    @Test
    void rejectsUndecodedLeaf() {
        Projection.Of of = withConstant(new Projection.Column.Physical(ColumnPath.of("n"), ColumnPath.of("n")));
        ParquetSchema producedSchema =
                OutputBatches.producedSchema(sourceBatch().projectedSchema(), of);
        DefaultParquetRecordBatch withoutN = structBatch();

        assertThatThrownBy(() -> OutputBatches.produce(withoutN, of, producedSchema))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not decoded: n");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("absentPrimitives")
    void absentPrimitive(SchemaNode.Primitive type, Class<? extends ColumnVector> vectorClass) {
        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        SchemaNode.Primitive leaf = (SchemaNode.Primitive) topLevel(produced, 0);
        assertThat(leaf.name()).isEqualTo("x");
        assertThat(leaf.repetition()).isEqualTo(Repetition.OPTIONAL);
        assertThat(leaf.kind()).isEqualTo(type.kind());
        assertThat(leaf.typeLength()).isEqualTo(type.typeLength());
        assertThat(leaf.logicalType()).isEqualTo(type.logicalType());
        assertThat(produced.columns().get(X)).isInstanceOf(vectorClass);
        assertRowsNull(produced, X);
    }

    @Test
    void absentStruct() {
        SchemaNode.Group inner = group("inner", Optional.empty(), leaf("x", PrimitiveKind.DOUBLE, null));
        SchemaNode.Group type = group("src", Optional.empty(), leaf("a", PrimitiveKind.INT32, null), inner);

        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        SchemaNode.Group node = (SchemaNode.Group) topLevel(produced, 0);
        assertThat(node.name()).isEqualTo("x");
        assertThat(node.repetition()).isEqualTo(Repetition.OPTIONAL);
        assertThat(node.children()).isEqualTo(type.children());
        assertThat(produced.columns()).containsOnlyKeys(X, ColumnPath.of("x", "a"), ColumnPath.of("x", "inner", "x"));
        assertThat(produced.columns().get(X)).isInstanceOf(StructVector.class);
        assertRowsNull(produced, X);
        assertRowsNull(produced, ColumnPath.of("x", "a"));
        assertRowsNull(produced, ColumnPath.of("x", "inner", "x"));
    }

    @Test
    void absentList() {
        SchemaNode.Group type = list(leaf("element", PrimitiveKind.INT32, null));

        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        assertThat(topLevel(produced, 0)).isEqualTo(optionalAt(type, 0));
        assertThat(produced.columns()).containsOnlyKeys(X);
        ListVector list = (ListVector) produced.columns().get(X);
        assertThat(list.child()).isInstanceOf(IntVector.class);
        assertThat(list.child().size()).isZero();
        assertRowsNull(produced, X);
    }

    @Test
    void absentMap() {
        SchemaNode.Primitive key = new SchemaNode.Primitive(
                "key",
                Repetition.REQUIRED,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.StringType()),
                -1);
        SchemaNode.Group keyValue = new SchemaNode.Group(
                "key_value",
                Repetition.REPEATED,
                List.of(key, leaf("value", PrimitiveKind.INT64, null)),
                Optional.empty(),
                -1);
        SchemaNode.Group type = group("src", Optional.of(new LogicalType.MapType()), keyValue);

        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        assertThat(topLevel(produced, 0)).isEqualTo(optionalAt(type, 0));
        assertThat(produced.columns()).containsOnlyKeys(X);
        MapVector map = (MapVector) produced.columns().get(X);
        assertThat(map.keys()).isInstanceOf(BinaryVector.class);
        assertThat(map.values().size()).isZero();
        assertRowsNull(produced, X);
    }

    @Test
    void absentListOfStruct() {
        SchemaNode.Group element = group(
                "element",
                Optional.empty(),
                leaf("a", PrimitiveKind.INT32, null),
                leaf("b", PrimitiveKind.DOUBLE, null));
        SchemaNode.Group type = list(element);

        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        assertThat(topLevel(produced, 0)).isEqualTo(optionalAt(type, 0));
        assertThat(produced.columns()).containsOnlyKeys(X);
        ListVector list = (ListVector) produced.columns().get(X);
        assertThat(list.child()).isInstanceOf(StructVector.class);
        assertThat(list.child().size()).isZero();
        assertRowsNull(produced, X);
    }

    @Test
    void absentNextToPhysical() {
        SchemaNode.Group type = group("src", Optional.empty(), leaf("a", PrimitiveKind.INT32, null));
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(
                new Projection.Column.Physical(ColumnPath.of("id"), ColumnPath.of("id")),
                new Projection.Column.Absent(X, type),
                new Projection.Column.Physical(ColumnPath.of("n"), ColumnPath.of("n"))));

        ParquetRecordBatch produced = produced(sourceBatch(), (Projection.Of) Projection.of(columns));

        assertThat(produced.projectedSchema().root().children())
                .extracting(SchemaNode::name)
                .containsExactly("id", "x", "n");
        assertThat(produced.materialize(1).getInt(0)).isEqualTo(2);
        assertThat(produced.materialize(1).get(1)).isNull();
        assertThat(produced.materialize(1).getInt(2)).isEqualTo(20);
    }

    @Test
    void absentVariant() {
        SchemaNode.Group type = group(
                "src",
                Optional.of(new LogicalType.Variant()),
                leaf("metadata", PrimitiveKind.BYTE_ARRAY, null),
                leaf("value", PrimitiveKind.BYTE_ARRAY, null));

        ParquetRecordBatch produced = produced(sourceBatch(), absentOnly(type));

        assertThat(produced.columns().get(X)).isInstanceOf(VariantVector.class);
        assertThat(produced.columns()).containsOnlyKeys(X, ColumnPath.of("x", "metadata"), ColumnPath.of("x", "value"));
        assertRowsNull(produced, X);
    }

    @Test
    void absentShreddedVariantFails() {
        SchemaNode.Group type = group(
                "src",
                Optional.of(new LogicalType.Variant()),
                leaf("metadata", PrimitiveKind.BYTE_ARRAY, null),
                leaf("value", PrimitiveKind.BYTE_ARRAY, null),
                leaf("typed_value", PrimitiveKind.INT64, null));
        DefaultParquetRecordBatch base = sourceBatch();
        AtomicBoolean baseClosed = new AtomicBoolean(false);
        base.attachReleaseAction(() -> baseClosed.set(true));
        Projection.Of of = absentOnly(type);
        ParquetSchema producedSchema = OutputBatches.producedSchema(base.projectedSchema(), of);

        assertThatThrownBy(() -> OutputBatches.produce(base, of, producedSchema))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("shredded Variant")
                .hasMessageContaining("x");
        assertThat(baseClosed).isTrue();
    }

    static Stream<Arguments> absentPrimitives() {
        return Stream.of(
                Arguments.of(leaf("src", PrimitiveKind.BOOLEAN, null), BooleanVector.class),
                Arguments.of(leaf("src", PrimitiveKind.INT32, null), IntVector.class),
                Arguments.of(leaf("src", PrimitiveKind.INT32, new LogicalType.DateType()), IntVector.class),
                Arguments.of(leaf("src", PrimitiveKind.INT32, new LogicalType.Decimal(2, 9)), IntVector.class),
                Arguments.of(leaf("src", PrimitiveKind.INT64, null), LongVector.class),
                Arguments.of(
                        leaf("src", PrimitiveKind.INT64, new LogicalType.Timestamp(true, LogicalType.TimeUnit.NANOS)),
                        LongVector.class),
                Arguments.of(leaf("src", PrimitiveKind.INT96, null), Int96Vector.class),
                Arguments.of(leaf("src", PrimitiveKind.FLOAT, null), FloatVector.class),
                Arguments.of(leaf("src", PrimitiveKind.DOUBLE, null), DoubleVector.class),
                Arguments.of(leaf("src", PrimitiveKind.BYTE_ARRAY, new LogicalType.StringType()), BinaryVector.class),
                Arguments.of(
                        leaf("src", PrimitiveKind.BYTE_ARRAY, new LogicalType.Geometry(Optional.empty())),
                        BinaryVector.class),
                Arguments.of(uuidLeaf(), FixedLenBinaryVector.class));
    }

    private static void assertRowsNull(ParquetRecordBatch produced, ColumnPath path) {
        ColumnVector vector = produced.columns().get(path);
        for (int row = 0; row < produced.rowCount(); row++) {
            assertThat(vector.isNull(row)).isTrue();
            if (path.numParts() == 1) {
                assertThat(produced.materialize(row).get(path)).isNull();
            }
        }
    }

    private static Projection.Of absentOnly(SchemaNode type) {
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(List.of(new Projection.Column.Absent(X, type)));
        return (Projection.Of) Projection.of(columns);
    }

    private static ParquetRecordBatch produced(ParquetRecordBatch base, Projection.Of of) {
        return OutputBatches.produce(base, of, OutputBatches.producedSchema(base.projectedSchema(), of));
    }

    /** The node expected for an absent column {@code x} of {@code type}: optional, at the given field id. */
    private static SchemaNode.Group optionalAt(SchemaNode.Group type, int fieldId) {
        return new SchemaNode.Group("x", Repetition.OPTIONAL, type.children(), type.logicalType(), fieldId);
    }

    private static SchemaNode.Primitive leaf(String name, PrimitiveKind kind, LogicalType logicalType) {
        return new SchemaNode.Primitive(
                name, Repetition.REQUIRED, kind, OptionalInt.empty(), Optional.ofNullable(logicalType), 7);
    }

    private static SchemaNode.Primitive uuidLeaf() {
        return new SchemaNode.Primitive(
                "src",
                Repetition.REQUIRED,
                PrimitiveKind.FIXED_LEN_BYTE_ARRAY,
                OptionalInt.of(16),
                Optional.of(new LogicalType.UuidType()),
                7);
    }

    private static SchemaNode.Group group(String name, Optional<LogicalType> logicalType, SchemaNode... children) {
        return new SchemaNode.Group(name, Repetition.REQUIRED, List.of(children), logicalType, 7);
    }

    /** A three-level list of {@code element}. */
    private static SchemaNode.Group list(SchemaNode element) {
        SchemaNode.Group repeated =
                new SchemaNode.Group("list", Repetition.REPEATED, List.of(element), Optional.empty(), -1);
        return group("src", Optional.of(new LogicalType.ListType()), repeated);
    }

    private static Projection.Of withConstant(Projection.Column passThrough) {
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>(
                List.of(passThrough, new Projection.Column.Constant(ColumnPath.of("k"), new Value.IntVal(7))));
        return (Projection.Of) Projection.of(columns);
    }

    private static SchemaNode topLevel(ParquetRecordBatch batch, int index) {
        return batch.projectedSchema().root().children().get(index);
    }

    /** A batch of {@code id} and the struct {@code s {a, b}}, assembled the way a nested read presents it. */
    private static DefaultParquetRecordBatch structBatch() {
        SchemaNode.Primitive idLeaf = new SchemaNode.Primitive(
                "id", Repetition.REQUIRED, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 1);
        SchemaNode.Primitive aLeaf = new SchemaNode.Primitive(
                "a", Repetition.OPTIONAL, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 3);
        SchemaNode.Primitive bLeaf = new SchemaNode.Primitive(
                "b", Repetition.OPTIONAL, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 4);
        SchemaNode.Group struct =
                new SchemaNode.Group("s", Repetition.OPTIONAL, List.of(aLeaf, bLeaf), Optional.empty(), 2);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(idLeaf, struct), Optional.empty(), 0);

        IntVector a = IntVector.materialized(new int[] {1, 2}, Validity.allValid(2));
        IntVector b = IntVector.materialized(new int[] {10, 20}, Validity.allValid(2));
        Map<ColumnPath, ColumnVector> children = new LinkedHashMap<>();
        children.put(ColumnPath.of("a"), a);
        children.put(ColumnPath.of("b"), b);
        Map<ColumnPath, ColumnVector> columns = new LinkedHashMap<>();
        columns.put(ColumnPath.of("id"), IntVector.materialized(new int[] {1, 2}, Validity.allValid(2)));
        columns.put(ColumnPath.of("s"), new StructVector(children, Validity.allValid(2), 2));
        columns.put(ColumnPath.of("s", "a"), a);
        columns.put(ColumnPath.of("s", "b"), b);
        return DefaultParquetRecordBatch.ofHeap(new ParquetSchema(root), columns, 2);
    }

    private static DefaultParquetRecordBatch sourceBatch() {
        SchemaNode.Primitive idLeaf = new SchemaNode.Primitive(
                "id", Repetition.OPTIONAL, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 1);
        SchemaNode.Primitive nLeaf = new SchemaNode.Primitive(
                "n", Repetition.OPTIONAL, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 2);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(idLeaf, nLeaf), Optional.empty(), 0);
        ParquetSchema schema = new ParquetSchema(root);

        Map<ColumnPath, ColumnVector> columns = new LinkedHashMap<>();
        columns.put(ColumnPath.of("id"), IntVector.materialized(new int[] {1, 2}, Validity.allValid(2)));
        columns.put(ColumnPath.of("n"), IntVector.materialized(new int[] {10, 20}, Validity.allValid(2)));
        return DefaultParquetRecordBatch.ofHeap(schema, columns, 2);
    }

    private static DefaultParquetRecordBatch sourceBatchWithRowPosition() {
        SchemaNode.Primitive nLeaf = new SchemaNode.Primitive(
                "n", Repetition.OPTIONAL, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 1);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(nLeaf), Optional.empty(), 0);
        ParquetSchema schema = new ParquetSchema(root);

        Map<ColumnPath, ColumnVector> columns = new LinkedHashMap<>();
        columns.put(ColumnPath.of("n"), IntVector.materialized(new int[] {10, 20}, Validity.allValid(2)));
        columns.put(ColumnPath.of("_pos"), LongVector.rowPositions(1000L, Selection.ALL, 2));
        return DefaultParquetRecordBatch.ofHeap(schema, columns, 2);
    }
}
