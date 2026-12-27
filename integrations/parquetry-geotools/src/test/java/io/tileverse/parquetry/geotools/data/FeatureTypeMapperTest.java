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
package io.tileverse.parquetry.geotools.data;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.stream.Stream;

import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.AttributeDescriptor;
import org.geotools.api.feature.type.GeometryDescriptor;
import org.geotools.data.nested.NestedType;
import org.geotools.data.nested.NestedType.ListType;
import org.geotools.data.nested.NestedType.MapType;
import org.geotools.data.nested.NestedType.StructType;
import org.geotools.referencing.CRS;
import org.geotools.util.factory.Hints;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;

import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.dataset.GeoParquetDataset;
import io.tileverse.parquetry.dataset.ParquetSource;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.format.LogicalType.TimeUnit;
import io.tileverse.parquetry.geotools.data.FeatureTypeMapper.AttributeMapping;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;
import io.tileverse.parquetry.testkit.TestCorpus;

class FeatureTypeMapperTest {

    private static List<AttributeMapping> attributes() {
        return List.of(
                new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class),
                new AttributeMapping("id", ColumnPath.of("id"), false, Long.class),
                new AttributeMapping("name", ColumnPath.of("name"), false, String.class),
                new AttributeMapping("blob", ColumnPath.of("blob"), false, byte[].class));
    }

    @Test
    void autoDetectsIdColumnAsFeatureId() {
        Optional<AttributeMapping> fid = FeatureTypeMapper.resolveFidAttribute("t", null, attributes(), Map.of());
        assertThat(fid).map(AttributeMapping::name).hasValue("id");
    }

    @Test
    void configuredColumnOverridesAutoDetection() {
        Optional<AttributeMapping> fid = FeatureTypeMapper.resolveFidAttribute("t", "name", attributes(), Map.of());
        assertThat(fid).map(AttributeMapping::name).hasValue("name");
    }

    @Test
    void noIdColumnAndNoOverrideResolvesToNone() {
        List<AttributeMapping> noId = List.of(
                new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class),
                new AttributeMapping("name", ColumnPath.of("name"), false, String.class));
        assertThat(FeatureTypeMapper.resolveFidAttribute("t", null, noId, Map.of()))
                .isEmpty();
    }

    @Test
    void idNullInSomeFiles() {
        Map<ColumnPath, String> nullInSomeFiles = Map.of(ColumnPath.of("id"), "b.parquet");
        assertThat(FeatureTypeMapper.resolveFidAttribute("t", null, attributes(), nullInSomeFiles))
                .isEmpty();
    }

    @Test
    void fidNullInSomeFiles() {
        List<AttributeMapping> attributes = attributes();
        Map<ColumnPath, String> nullInSomeFiles = Map.of(ColumnPath.of("name"), "b.parquet");
        assertThatThrownBy(() -> FeatureTypeMapper.resolveFidAttribute("t", "name", attributes, nullInSomeFiles))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("feature id column 'name' is null in 'b.parquet' of feature type 't'");
    }

    @Test
    void configuredMissingColumnIsRejected() {
        List<AttributeMapping> attributes = attributes();
        assertThatThrownBy(() -> FeatureTypeMapper.resolveFidAttribute("t", "nope", attributes, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nope");
    }

    @Test
    void configuredGeometryColumnIsRejected() {
        List<AttributeMapping> attributes = attributes();
        assertThatThrownBy(() -> FeatureTypeMapper.resolveFidAttribute("t", "geom", attributes, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void configuredBinaryColumnIsRejected() {
        List<AttributeMapping> attributes = attributes();
        assertThatThrownBy(() -> FeatureTypeMapper.resolveFidAttribute("t", "blob", attributes, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void bindsUuidLogicalTypeToJavaUuid() {
        Optional<Class<?>> binding =
                FeatureTypeMapper.resolveBinding(PrimitiveKind.FIXED_LEN_BYTE_ARRAY, uuidLogicalType());
        assertThat(binding).hasValue(UUID.class);
    }

    @Test
    void bindsPlainFixedLenByteArrayToByteArray() {
        Optional<Class<?>> binding =
                FeatureTypeMapper.resolveBinding(PrimitiveKind.FIXED_LEN_BYTE_ARRAY, Optional.empty());
        assertThat(binding).hasValue(byte[].class);
    }

    @Test
    void bindsDateToLocalDate() {
        Optional<Class<?>> binding =
                FeatureTypeMapper.resolveBinding(PrimitiveKind.INT32, Optional.of(new LogicalType.DateType()));
        assertThat(binding).hasValue(LocalDate.class);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("decimalEncodings")
    void bindsADecimalOfAnyEncodingToBigDecimal(String name, PrimitiveKind kind) {
        Optional<Class<?>> binding = FeatureTypeMapper.resolveBinding(kind, Optional.of(new LogicalType.Decimal(2, 9)));
        assertThat(binding).hasValue(BigDecimal.class);
    }

    private static Stream<Arguments> decimalEncodings() {
        return Stream.of(
                Arguments.of("INT32", PrimitiveKind.INT32),
                Arguments.of("INT64", PrimitiveKind.INT64),
                Arguments.of("FIXED_LEN_BYTE_ARRAY", PrimitiveKind.FIXED_LEN_BYTE_ARRAY));
    }

    @Test
    void keepsAByteArrayDecimalAsBytes() {
        Optional<Class<?>> binding =
                FeatureTypeMapper.resolveBinding(PrimitiveKind.BYTE_ARRAY, Optional.of(new LogicalType.Decimal(2, 9)));
        assertThat(binding).hasValue(byte[].class);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("timeEncodings")
    void bindsATimeToLocalTime(String name, PrimitiveKind kind, TimeUnit unit) {
        Optional<Class<?>> binding =
                FeatureTypeMapper.resolveBinding(kind, Optional.of(new LogicalType.Time(false, unit)));
        assertThat(binding).hasValue(LocalTime.class);
    }

    private static Stream<Arguments> timeEncodings() {
        return Stream.of(
                Arguments.of("INT32 millis", PrimitiveKind.INT32, TimeUnit.MILLIS),
                Arguments.of("INT64 micros", PrimitiveKind.INT64, TimeUnit.MICROS),
                Arguments.of("INT64 nanos", PrimitiveKind.INT64, TimeUnit.NANOS));
    }

    @Test
    void scalarMappingRecordsThePhysicalKind() {
        ParquetSchema schema = schemaWithDecimalAmount();

        FeatureTypeMapper.Mapping mapping = FeatureTypeMapper.map("t", null, schema, Optional.empty(), null, Map.of());

        AttributeMapping amount = attribute(mapping, "amount");
        assertThat(amount.binding()).isEqualTo(BigDecimal.class);
        assertThat(amount.kind()).isEqualTo(PrimitiveKind.INT32);
        assertThat(amount.logicalType()).contains(new LogicalType.Decimal(2, 9));
    }

    @Test
    void bindsUtcTimestampToInstant() {
        Optional<Class<?>> binding = FeatureTypeMapper.resolveBinding(
                PrimitiveKind.INT64, Optional.of(new LogicalType.Timestamp(true, TimeUnit.MICROS)));
        assertThat(binding).hasValue(Instant.class);
    }

    @Test
    void bindsLocalTimestampToLocalDateTime() {
        Optional<Class<?>> binding = FeatureTypeMapper.resolveBinding(
                PrimitiveKind.INT64, Optional.of(new LogicalType.Timestamp(false, TimeUnit.NANOS)));
        assertThat(binding).hasValue(LocalDateTime.class);
    }

    @Test
    void bindsPlainInt64ToLong() {
        Optional<Class<?>> binding = FeatureTypeMapper.resolveBinding(PrimitiveKind.INT64, Optional.empty());
        assertThat(binding).hasValue(Long.class);
    }

    @Test
    void autoDetectsUuidIdColumnAsFeatureId() {
        Optional<AttributeMapping> fid =
                FeatureTypeMapper.resolveFidAttribute("t", null, attributesWithUuidId(), Map.of());
        assertThat(fid).map(AttributeMapping::name).hasValue("id");
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void configuredUuidColumnIsAcceptedAsFeatureId() {
        Optional<AttributeMapping> fid =
                FeatureTypeMapper.resolveFidAttribute("t", "id", attributesWithUuidId(), Map.of());
        assertThat(fid).map(AttributeMapping::binding).isPresent().hasValue((Class) UUID.class);
    }

    private static Optional<LogicalType> uuidLogicalType() {
        return Optional.of(new LogicalType.UuidType());
    }

    private static List<AttributeMapping> attributesWithUuidId() {
        return List.of(
                new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class),
                new AttributeMapping("id", ColumnPath.of("id"), false, UUID.class),
                new AttributeMapping("name", ColumnPath.of("name"), false, String.class));
    }

    @Test
    void mapsExampleGeoParquetToSimpleFeatureType(@TempDir Path dir) {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);
        try (ByteRangeSource src = ByteRangeSource.ofFile(file)) {
            ParquetSource ds = ParquetSource.open(src);
            Optional<GeoParquetMetadata> geo =
                    Optional.of(GeoParquetMetadata.parse(ds.keyValueMetadata().get("geo")));
            FeatureTypeMapper.Mapping mapping =
                    FeatureTypeMapper.map("example", null, ds.schema(), geo, null, Map.of());
            SimpleFeatureType ft = mapping.featureType();

            // the file declares ["Polygon", "MultiPolygon"]
            GeometryDescriptor geom = ft.getGeometryDescriptor();
            assertThat(geom).isNotNull();
            assertThat(geom.getType().getBinding()).isEqualTo(MultiPolygon.class);
            assertThat(attribute(mapping, geom.getLocalName()).binding()).isEqualTo(MultiPolygon.class);
            assertThat(ft.getCoordinateReferenceSystem()).isNotNull();

            assertThat(ft.getAttributeDescriptors())
                    .extracting(d -> d.getLocalName())
                    .contains("name");
            assertThat(mapping.attributes()).isNotEmpty();
            assertThat(mapping.attributes())
                    .allSatisfy(a -> assertThat(a.path()).isNotNull());
        }
    }

    @Test
    void mapsNestedColumnsToSingleAttributesWithoutFlattening(@TempDir Path dir) throws Exception {
        FeatureTypeMapper.Mapping mapping = mapNestedFixture(dir);
        SimpleFeatureType ft = mapping.featureType();

        List<String> names = ft.getAttributeDescriptors().stream()
                .map(AttributeDescriptor::getLocalName)
                .toList();
        assertThat(names)
                .containsExactlyInAnyOrder("id", "geometry", "brand", "addresses", "tags")
                .as("nested columns must not be flattened to dotted attribute names")
                .doesNotContain("addresses.list.element.locality", "brand.name");
    }

    @Test
    void bindsNestedAttributesToListOrMap(@TempDir Path dir) throws Exception {
        SimpleFeatureType ft = mapNestedFixture(dir).featureType();

        assertThat(ft.getDescriptor("addresses").getType().getBinding()).isEqualTo(List.class);
        assertThat(ft.getDescriptor("brand").getType().getBinding()).isEqualTo(Map.class);
        assertThat(ft.getDescriptor("tags").getType().getBinding()).isEqualTo(Map.class);
    }

    @Test
    void recordsNestedTypeInDescriptorUserData(@TempDir Path dir) throws Exception {
        SimpleFeatureType ft = mapNestedFixture(dir).featureType();

        assertThat(ft.getDescriptor("addresses").getUserData().get(NestedType.USER_DATA_KEY))
                .isInstanceOf(ListType.class);
        assertThat(ft.getDescriptor("brand").getUserData().get(NestedType.USER_DATA_KEY))
                .isInstanceOf(StructType.class);
        assertThat(ft.getDescriptor("tags").getUserData().get(NestedType.USER_DATA_KEY))
                .isInstanceOf(MapType.class);
    }

    @Test
    void nestedAttributeMappingExposesItsTopLevelPathAndType(@TempDir Path dir) throws Exception {
        FeatureTypeMapper.Mapping mapping = mapNestedFixture(dir);

        AttributeMapping addresses = attribute(mapping, "addresses");
        assertThat(addresses.nestedType()).isInstanceOf(ListType.class);
        assertThat(addresses.path()).isEqualTo(ColumnPath.of("addresses"));

        AttributeMapping id = attribute(mapping, "id");
        assertThat(id.nestedType()).isNull();
    }

    @Test
    void keepsGeometryAsTheDefaultGeometryOverNestedColumns(@TempDir Path dir) throws Exception {
        SimpleFeatureType ft = mapNestedFixture(dir).featureType();

        GeometryDescriptor geom = ft.getGeometryDescriptor();
        assertThat(geom).isNotNull();
        assertThat(geom.getLocalName()).isEqualTo("geometry");
        assertThat(geom.getType().getBinding()).isEqualTo(Point.class);
    }

    private static FeatureTypeMapper.Mapping mapNestedFixture(Path dir) throws Exception {
        Path file = dir.resolve("nested.parquet");
        NestedFixtures.writeSample(file);
        try (FilesetCatalog catalog = NestedFixtures.openCatalog(file)) {
            GeoParquetDataset dataset = (GeoParquetDataset) catalog.dataset("nested");
            return FeatureTypeMapper.map("nested", null, dataset.schema(), dataset.geoMetadata(), null, Map.of());
        }
    }

    private static AttributeMapping attribute(FeatureTypeMapper.Mapping mapping, String name) {
        return mapping.attributes().stream()
                .filter(attr -> attr.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no attribute named '" + name + "'"));
    }

    @Test
    void hidesDeclaredBboxCoveringColumnsFromTheFeatureType() {
        ParquetSchema schema = schemaWithBoxStruct("geom_bbox");
        String geoJson = """
                {"version":"1.1.0","primary_column":"geom","columns":{"geom":{"encoding":"WKB",\
                "geometry_types":[],"covering":{"bbox":{"xmin":["geom_bbox","xmin"],"ymin":["geom_bbox","ymin"],\
                "xmax":["geom_bbox","xmax"],"ymax":["geom_bbox","ymax"]}}}}}""";

        FeatureTypeMapper.Mapping mapping = FeatureTypeMapper.map(
                "countries", null, schema, Optional.of(GeoParquetMetadata.parse(geoJson)), null, Map.of());

        assertThat(attributeNames(mapping))
                .contains("geom", "name")
                .as("the bbox covering is an internal spatial index, not a user attribute")
                .doesNotContain("geom_bbox");
    }

    // GeoParquet 1.0 writers such as Overture and GDAL write the bbox struct without declaring it.
    @Test
    void hidesUndeclaredBboxStruct() {
        ParquetSchema schema = schemaWithBoxStruct("bbox");
        String geoJson = """
                {"version":"1.0.0","primary_column":"geom","columns":{"geom":{"encoding":"WKB",\
                "geometry_types":[]}}}""";

        FeatureTypeMapper.Mapping mapping = FeatureTypeMapper.map(
                "buildings", null, schema, Optional.of(GeoParquetMetadata.parse(geoJson)), null, Map.of());

        assertThat(attributeNames(mapping)).contains("geom", "name").doesNotContain("bbox");
    }

    private static List<String> attributeNames(FeatureTypeMapper.Mapping mapping) {
        return mapping.featureType().getAttributeDescriptors().stream()
                .map(AttributeDescriptor::getLocalName)
                .toList();
    }

    @Test
    void resolvesNativeAuthorityCodeCrsToEpsg() throws Exception {
        ParquetSchema schema = schemaWithNativeGeometryCrs(new ParquetCrs.AuthorityCode("EPSG", "3857"));

        FeatureTypeMapper.Mapping mapping =
                FeatureTypeMapper.map("native", null, schema, Optional.empty(), null, Map.of());
        org.geotools.api.referencing.crs.CoordinateReferenceSystem crs =
                mapping.featureType().getCoordinateReferenceSystem();

        assertThat(CRS.lookupEpsgCode(crs, false))
                .as("an EPSG:3857 native crs reference resolves to EPSG:3857 through the registry")
                .isEqualTo(3857);
    }

    // The Parquet spec reads an absent native crs as OGC:CRS84. Without a "geo" entry nothing says otherwise.
    @Test
    void nativeGeometryWithoutCrsIsCrs84() {
        ParquetSchema schema = schemaWithNativeGeometry(Optional.empty());

        FeatureTypeMapper.Mapping mapping =
                FeatureTypeMapper.map("native", null, schema, Optional.empty(), null, Map.of());
        org.geotools.api.referencing.crs.CoordinateReferenceSystem crs =
                mapping.featureType().getCoordinateReferenceSystem();

        assertThat(crs).isNotNull();
        assertThat(CRS.getAxisOrder(crs)).isEqualTo(CRS.AxisOrder.EAST_NORTH);
    }

    @Test
    void zRecordsCoordinateDimension() {
        FeatureTypeMapper.Mapping mapping = mapGeomDeclaring("[\"Point Z\"]");

        GeometryDescriptor geom = mapping.featureType().getGeometryDescriptor();
        assertThat(geom.getType().getBinding()).isEqualTo(Point.class);
        assertThat(geom.getUserData()).containsEntry(Hints.COORDINATE_DIMENSION, 3);
    }

    @Test
    void noTypesLeaveNoDimension() {
        FeatureTypeMapper.Mapping mapping = mapGeomDeclaring("[]");

        GeometryDescriptor geom = mapping.featureType().getGeometryDescriptor();
        assertThat(geom.getType().getBinding()).isEqualTo(Geometry.class);
        assertThat(attribute(mapping, "geom").binding()).isEqualTo(Geometry.class);
        assertThat(geom.getUserData()).doesNotContainKey(Hints.COORDINATE_DIMENSION);
    }

    // Iceberg tables and plain Parquet files have a geometry annotation and no geo metadata.
    @Test
    void noGeoMetadataBindsGeometry() {
        ParquetSchema schema = schemaWithNativeGeometry(Optional.empty());

        FeatureTypeMapper.Mapping mapping =
                FeatureTypeMapper.map("native", null, schema, Optional.empty(), null, Map.of());

        GeometryDescriptor geom = mapping.featureType().getGeometryDescriptor();
        assertThat(geom.getType().getBinding()).isEqualTo(Geometry.class);
        assertThat(geom.getUserData()).doesNotContainKey(Hints.COORDINATE_DIMENSION);
    }

    /** Maps a schema with one geometry column {@code geom} whose geo metadata declares {@code typesJson}. */
    private static FeatureTypeMapper.Mapping mapGeomDeclaring(String typesJson) {
        ParquetSchema schema = schemaWithNativeGeometry(Optional.empty());
        String geoJson = """
                {"version":"1.1.0","primary_column":"geom","columns":{"geom":{"encoding":"WKB",\
                "geometry_types":%s}}}""".formatted(typesJson);
        return FeatureTypeMapper.map(
                "typed", null, schema, Optional.of(GeoParquetMetadata.parse(geoJson)), null, Map.of());
    }

    private static ParquetSchema schemaWithDecimalAmount() {
        SchemaNode.Primitive amount = new SchemaNode.Primitive(
                "amount",
                Repetition.OPTIONAL,
                PrimitiveKind.INT32,
                OptionalInt.empty(),
                Optional.of(new LogicalType.Decimal(2, 9)),
                -1);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(amount), Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    private static ParquetSchema schemaWithNativeGeometryCrs(ParquetCrs crs) {
        return schemaWithNativeGeometry(Optional.of(crs));
    }

    private static ParquetSchema schemaWithNativeGeometry(Optional<ParquetCrs> crs) {
        SchemaNode.Primitive geom = new SchemaNode.Primitive(
                "geom",
                Repetition.OPTIONAL,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.Geometry(crs)),
                -1);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(geom), Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    /** A geometry, a name, and a struct named {@code structName} holding the four leaves of a box. */
    private static ParquetSchema schemaWithBoxStruct(String structName) {
        SchemaNode.Primitive geom = new SchemaNode.Primitive(
                "geom",
                Repetition.OPTIONAL,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.Geometry(Optional.empty())),
                -1);
        SchemaNode.Primitive name = new SchemaNode.Primitive(
                "name",
                Repetition.OPTIONAL,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.StringType()),
                -1);
        SchemaNode.Group bbox = new SchemaNode.Group(
                structName,
                Repetition.OPTIONAL,
                List.of(coveringLeaf("xmin"), coveringLeaf("ymin"), coveringLeaf("xmax"), coveringLeaf("ymax")),
                Optional.empty(),
                -1);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(geom, name, bbox), Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    private static SchemaNode.Primitive coveringLeaf(String name) {
        return new SchemaNode.Primitive(
                name, Repetition.OPTIONAL, PrimitiveKind.FLOAT, OptionalInt.empty(), Optional.empty(), -1);
    }
}
