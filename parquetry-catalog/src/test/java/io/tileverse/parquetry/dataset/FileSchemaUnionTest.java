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
package io.tileverse.parquetry.dataset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.tileverse.parquetry.dataset.FileSchemaUnion.ColumnShape;
import io.tileverse.parquetry.dataset.FileSchemaUnion.ColumnShape.Missing;
import io.tileverse.parquetry.dataset.FileSchemaUnion.ColumnShape.Present;
import io.tileverse.parquetry.dataset.FileSchemaUnion.ColumnShape.Widened;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;

class FileSchemaUnionTest {

    private static final LogicalType STRING = new LogicalType.StringType();

    @Test
    void equalSchemasAreUniform() {
        List<ParquetSchema> schemas =
                List.of(schema(intColumn("a"), stringColumn("b")), schema(intColumn("a"), stringColumn("b")));

        FileSchemaUnion union = FileSchemaUnion.of(schemas, List.of("one", "two"));

        assertThat(union.uniform()).isTrue();
        assertThat(union.schema()).isEqualTo(schemas.get(0));
        assertThat(union.shapeOf(1)).isSameAs(union.shapeOf(0));
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"), new Present("b"));
        assertThat(union.columnsMissingInSomeFiles()).isEmpty();
    }

    @Test
    void unionKeepsFirstSeenOrder() {
        FileSchemaUnion union = threeFilesWithMissingColumns();

        assertThat(union.uniform()).isFalse();
        assertThat(columnNames(union.schema())).containsExactly("a", "b", "c", "d");
    }

    @Test
    void missingColumnsPerFile() {
        FileSchemaUnion union = threeFilesWithMissingColumns();
        SchemaNode a = unionNode(union, "a");
        SchemaNode b = unionNode(union, "b");
        SchemaNode c = unionNode(union, "c");
        SchemaNode d = unionNode(union, "d");

        assertThat(union.shapeOf(0).columns())
                .containsExactly(new Present("a"), new Present("b"), new Missing("c", c), new Missing("d", d));
        assertThat(union.shapeOf(1).columns())
                .containsExactly(new Present("a"), new Missing("b", b), new Present("c"), new Missing("d", d));
        assertThat(union.shapeOf(2).columns())
                .containsExactly(new Missing("a", a), new Present("b"), new Missing("c", c), new Present("d"));
        assertThat(union.columnsMissingInSomeFiles())
                .containsExactly(
                        entry(ColumnPath.of("a"), "C"),
                        entry(ColumnPath.of("b"), "B"),
                        entry(ColumnPath.of("c"), "A"),
                        entry(ColumnPath.of("d"), "A"));
    }

    @Test
    void equalSchemasShareShape() {
        ParquetSchema first = schema(intColumn("a"));
        ParquetSchema second = schema(intColumn("a"), stringColumn("b"));
        ParquetSchema third = schema(intColumn("a"));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(first, second, third), List.of("A", "B", "C"));

        assertThat(union.shapeOf(2)).isSameAs(union.shapeOf(0));
        assertThat(union.shapeOf(1)).isNotSameAs(union.shapeOf(0));
        assertThat(union.shapeOf(2).fileSchema()).isEqualTo(third);
    }

    @Test
    void columnOrderPerShape() {
        ParquetSchema ordered = schema(intColumn("a"), stringColumn("b"), longColumn("c"));
        ParquetSchema swapped = schema(stringColumn("b"), intColumn("a"), longColumn("c"));
        ParquetSchema partial = schema(intColumn("a"), longColumn("c"));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(ordered, swapped, partial), List.of("A", "B", "C"));

        assertThat(union.shapeOf(0).inUnionOrder()).isTrue();
        assertThat(union.shapeOf(1).inUnionOrder()).isFalse();
        assertThat(union.shapeOf(2).inUnionOrder()).isTrue();
    }

    @Test
    void fieldIdsAreIgnored() {
        ParquetSchema first = schema(withFieldId(intColumn("a"), 1), withFieldId(stringColumn("b"), 2));
        ParquetSchema second = schema(withFieldId(intColumn("a"), 7), withFieldId(stringColumn("b"), 8));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(first, second), List.of("A", "B"));

        assertThat(union.uniform()).isFalse();
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"), new Present("b"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("a"), new Present("b"));
    }

    @Test
    void topLevelRepetitionIsIgnored() {
        ParquetSchema required = schema(primitive("a", Repetition.REQUIRED, PrimitiveKind.INT64, null));
        ParquetSchema optional = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT64, null));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(required, optional), List.of("A", "B"));

        assertThat(unionNode(union, "a").repetition()).isEqualTo(Repetition.OPTIONAL);
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("a"));
    }

    @Test
    void nestedRepetitionMustAgree() {
        SchemaNode requiredChild = primitive("primary", Repetition.REQUIRED, PrimitiveKind.BYTE_ARRAY, STRING);
        SchemaNode optionalChild = primitive("primary", Repetition.OPTIONAL, PrimitiveKind.BYTE_ARRAY, STRING);
        ParquetSchema first = schema(struct("names", requiredChild));
        ParquetSchema second = schema(struct("names", optionalChild));

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(first, second), List.of("A", "B")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessageContaining("column 'names' is struct in 'A' and struct in 'B'")
                .hasMessageContaining("'names.primary'");
    }

    @Test
    void intWidensToLong() {
        ParquetSchema narrow = schema(intColumn("a"));
        ParquetSchema signed16 = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT32, signedInt(16)));
        ParquetSchema wide = schema(longColumn("a"));

        FileSchemaUnion narrowFirst = FileSchemaUnion.of(List.of(narrow, wide, signed16), List.of("A", "B", "C"));
        FileSchemaUnion wideFirst = FileSchemaUnion.of(List.of(wide, narrow), List.of("A", "B"));

        Widened widened = new Widened("a", PrimitiveKind.INT64);
        assertThat(unionNode(narrowFirst, "a")).isEqualTo(longColumn("a"));
        assertThat(narrowFirst.shapeOf(0).columns()).containsExactly(widened);
        assertThat(narrowFirst.shapeOf(1).columns()).containsExactly(new Present("a"));
        assertThat(narrowFirst.shapeOf(2).columns()).containsExactly(widened);
        assertThat(unionNode(wideFirst, "a")).isEqualTo(longColumn("a"));
        assertThat(wideFirst.shapeOf(0).columns()).containsExactly(new Present("a"));
        assertThat(wideFirst.shapeOf(1).columns()).containsExactly(widened);
    }

    @ParameterizedTest
    @MethodSource("intFileOrders")
    void intWidensInAnyOrder(List<String> order) {
        Map<String, ParquetSchema> schemas = Map.of(
                "plain", schema(intColumn("a")),
                "int16", schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT32, signedInt(16))),
                "long", schema(longColumn("a")));
        List<ParquetSchema> files = order.stream().map(schemas::get).toList();

        FileSchemaUnion union = FileSchemaUnion.of(files, order);

        assertThat(unionNode(union, "a")).isEqualTo(longColumn("a"));
        for (int file = 0; file < order.size(); file++) {
            ColumnShape expected =
                    "long".equals(order.get(file)) ? new Present("a") : new Widened("a", PrimitiveKind.INT64);
            assertThat(union.shapeOf(file).columns()).containsExactly(expected);
        }
    }

    static Stream<List<String>> intFileOrders() {
        return Stream.of(
                List.of("plain", "int16", "long"),
                List.of("plain", "long", "int16"),
                List.of("int16", "plain", "long"),
                List.of("int16", "long", "plain"),
                List.of("long", "plain", "int16"),
                List.of("long", "int16", "plain"));
    }

    @Test
    void mixedIntAnnotationsAreOneType() {
        ParquetSchema plain = schema(intColumn("a"));
        ParquetSchema int32 = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT32, signedInt(32)));
        ParquetSchema int16 = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT32, signedInt(16)));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(plain, int32, int16), List.of("A", "B", "C"));

        assertThat(unionNode(union, "a")).isEqualTo(intColumn("a"));
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("a"));
        assertThat(union.shapeOf(2).columns()).containsExactly(new Present("a"));
    }

    @Test
    void plainAndAnnotatedLong() {
        ParquetSchema plain = schema(longColumn("a"));
        ParquetSchema int64 = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT64, signedInt(64)));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(int64, plain), List.of("A", "B"));

        assertThat(unionNode(union, "a")).isEqualTo(longColumn("a"));
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("a"));
    }

    @Test
    void floatWidensToDouble() {
        ParquetSchema narrow = schema(primitive("x", Repetition.OPTIONAL, PrimitiveKind.FLOAT, null));
        ParquetSchema wide = schema(primitive("x", Repetition.OPTIONAL, PrimitiveKind.DOUBLE, null));

        FileSchemaUnion narrowFirst = FileSchemaUnion.of(List.of(narrow, wide), List.of("A", "B"));
        FileSchemaUnion wideFirst = FileSchemaUnion.of(List.of(wide, narrow), List.of("A", "B"));

        Widened widened = new Widened("x", PrimitiveKind.DOUBLE);
        SchemaNode wideNode = wide.root().children().get(0);
        assertThat(unionNode(narrowFirst, "x")).isEqualTo(wideNode);
        assertThat(narrowFirst.shapeOf(0).columns()).containsExactly(widened);
        assertThat(narrowFirst.shapeOf(1).columns()).containsExactly(new Present("x"));
        assertThat(unionNode(wideFirst, "x")).isEqualTo(wideNode);
        assertThat(wideFirst.shapeOf(0).columns()).containsExactly(new Present("x"));
        assertThat(wideFirst.shapeOf(1).columns()).containsExactly(widened);
    }

    @ParameterizedTest
    @MethodSource("annotatedInts")
    void annotatedIntsDoNotWiden(LogicalType annotation) {
        ParquetSchema annotated = schema(primitive("a", Repetition.OPTIONAL, PrimitiveKind.INT32, annotation));
        ParquetSchema wide = schema(longColumn("a"));

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(annotated, wide), List.of("A", "B")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessageContaining("column 'a' is INT32 (");
    }

    static Stream<LogicalType> annotatedInts() {
        return Stream.of(
                new LogicalType.DateType(),
                new LogicalType.Decimal(2, 9),
                new LogicalType.IntType((byte) 32, false),
                new LogicalType.Time(true, LogicalType.TimeUnit.MILLIS));
    }

    @Test
    void conflictNamesColumnAndFiles() {
        ParquetSchema first = schema(intColumn("a"));
        ParquetSchema second = schema(stringColumn("a"));
        List<String> locations = List.of("s3://bucket/one.parquet", "s3://bucket/two.parquet");

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(first, second), locations))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("column 'a' is INT32 in 's3://bucket/one.parquet'"
                        + " and BYTE_ARRAY (STRING) in 's3://bucket/two.parquet'");
    }

    @Test
    void conflictAfterWidening() {
        List<ParquetSchema> schemas =
                List.of(schema(intColumn("a")), schema(longColumn("a")), schema(stringColumn("a")));

        assertThatThrownBy(() -> FileSchemaUnion.of(schemas, List.of("A", "B", "C")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("column 'a' is INT64 in 'B' and BYTE_ARRAY (STRING) in 'C'");
    }

    @Test
    void repeatedVersusOptional() {
        ParquetSchema repeated = schema(primitive("a", Repetition.REPEATED, PrimitiveKind.INT32, null));
        ParquetSchema optional = schema(intColumn("a"));

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(repeated, optional), List.of("A", "B")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("column 'a' is repeated INT32 in 'A' and INT32 in 'B'");
    }

    @Test
    void missingRepeatedStaysRepeated() {
        SchemaNode tags = primitive("tags", Repetition.REPEATED, PrimitiveKind.BYTE_ARRAY, STRING);
        ParquetSchema withTags = schema(intColumn("a"), tags);
        ParquetSchema withoutTags = schema(intColumn("a"));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(withTags, withoutTags), List.of("A", "B"));

        assertThat(unionNode(union, "tags")).isEqualTo(tags);
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("a"), new Missing("tags", tags));
    }

    @Test
    void structFieldsMustMatch() {
        SchemaNode x = intColumn("x");
        SchemaNode y = intColumn("y");
        ParquetSchema first = schema(struct("s", x));
        ParquetSchema second = schema(struct("s", x, y));

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(first, second), List.of("A", "B")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessageContaining("column 's' is struct in 'A' and struct in 'B'")
                .hasMessageContaining("'s.y'");
    }

    @Test
    void nestedIntAnnotationsAgree() {
        SchemaNode plainInt = intColumn("x");
        SchemaNode int16 = primitive("x", Repetition.OPTIONAL, PrimitiveKind.INT32, signedInt(16));
        SchemaNode plainLong = longColumn("y");
        SchemaNode int64 = primitive("y", Repetition.OPTIONAL, PrimitiveKind.INT64, signedInt(64));
        ParquetSchema plain = schema(struct("s", plainInt, plainLong));
        ParquetSchema annotated = schema(struct("s", int16, int64));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(plain, annotated), List.of("A", "B"));

        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("s"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("s"));
    }

    @Test
    void nestedIntsDoNotWiden() {
        ParquetSchema narrow = schema(struct("s", intColumn("x")));
        ParquetSchema wide = schema(struct("s", longColumn("x")));

        assertThatThrownBy(() -> FileSchemaUnion.of(List.of(narrow, wide), List.of("A", "B")))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessageContaining("column 's' is struct in 'A' and struct in 'B'")
                .hasMessageContaining("'s.x'");
    }

    @Test
    void geometryIgnoresAnnotation() {
        LogicalType geometryA = new LogicalType.Geometry(Optional.of(new ParquetCrs.AuthorityCode("OGC", "CRS84")));
        LogicalType geometryB = new LogicalType.Geometry(Optional.of(new ParquetCrs.AuthorityCode("EPSG", "3857")));
        SchemaNode annotatedA = primitive("geometry", Repetition.OPTIONAL, PrimitiveKind.BYTE_ARRAY, geometryA);
        SchemaNode annotatedB = primitive("geometry", Repetition.OPTIONAL, PrimitiveKind.BYTE_ARRAY, geometryB);
        SchemaNode plain = primitive("geometry", Repetition.OPTIONAL, PrimitiveKind.BYTE_ARRAY, null);
        List<ParquetSchema> schemas = List.of(schema(plain), schema(annotatedA), schema(annotatedB));

        FileSchemaUnion union = FileSchemaUnion.of(schemas, List.of("A", "B", "C"));

        assertThat(union.schema().root().children()).containsExactly(annotatedA);
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("geometry"));
        assertThat(union.shapeOf(1).columns()).containsExactly(new Present("geometry"));
        assertThat(union.shapeOf(2).columns()).containsExactly(new Present("geometry"));
    }

    @Test
    void singleFileIsUniform() {
        ParquetSchema only = schema(intColumn("a"));

        FileSchemaUnion union = FileSchemaUnion.of(List.of(only), List.of("A"));

        assertThat(union.uniform()).isTrue();
        assertThat(union.schema()).isEqualTo(only);
        assertThat(union.shapeOf(0).columns()).containsExactly(new Present("a"));
    }

    private static FileSchemaUnion threeFilesWithMissingColumns() {
        ParquetSchema first = schema(intColumn("a"), stringColumn("b"));
        ParquetSchema second = schema(stringColumn("c"), intColumn("a"));
        ParquetSchema third = schema(stringColumn("b"), longColumn("d"));
        return FileSchemaUnion.of(List.of(first, second, third), List.of("A", "B", "C"));
    }

    private static List<String> columnNames(ParquetSchema schema) {
        return schema.root().children().stream().map(SchemaNode::name).toList();
    }

    private static SchemaNode unionNode(FileSchemaUnion union, String name) {
        return union.schema().find(ColumnPath.of(name)).orElseThrow();
    }

    private static ParquetSchema schema(SchemaNode... columns) {
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(columns), Optional.empty(), 0);
        return new ParquetSchema(root);
    }

    private static SchemaNode.Group struct(String name, SchemaNode... children) {
        return new SchemaNode.Group(name, Repetition.OPTIONAL, List.of(children), Optional.empty(), 0);
    }

    private static SchemaNode intColumn(String name) {
        return primitive(name, Repetition.OPTIONAL, PrimitiveKind.INT32, null);
    }

    private static SchemaNode longColumn(String name) {
        return primitive(name, Repetition.OPTIONAL, PrimitiveKind.INT64, null);
    }

    private static SchemaNode stringColumn(String name) {
        return primitive(name, Repetition.OPTIONAL, PrimitiveKind.BYTE_ARRAY, STRING);
    }

    private static SchemaNode primitive(
            String name, Repetition repetition, PrimitiveKind kind, LogicalType annotation) {
        Optional<LogicalType> logicalType = Optional.ofNullable(annotation);
        return new SchemaNode.Primitive(name, repetition, kind, OptionalInt.empty(), logicalType, 0);
    }

    private static SchemaNode withFieldId(SchemaNode column, int fieldId) {
        SchemaNode.Primitive p = (SchemaNode.Primitive) column;
        return new SchemaNode.Primitive(p.name(), p.repetition(), p.kind(), p.typeLength(), p.logicalType(), fieldId);
    }

    private static LogicalType signedInt(int bitWidth) {
        return new LogicalType.IntType((byte) bitWidth, true);
    }
}
