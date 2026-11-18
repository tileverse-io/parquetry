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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;

import io.tileverse.parquetry.dataset.GeoMetadataAggregator.FileGeoMetadata;
import io.tileverse.parquetry.format.BoundingBox;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoColumn;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;

class GeoMetadataAggregatorTest {

    // GeoParquet bbox JSON is [xmin, ymin, xmax, ymax]. File A covers (0,0)-(10,10); File B covers (5,5)-(20,20).
    private static final String GEO_A =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";
    private static final String GEO_B =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"LineString\"],\"bbox\":[5,5,20,20]}}}";
    private static final String GEO_OTHER_PRIMARY =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geom\",\"columns\":{\"geom\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,1,1]}}}";
    private static final String GEO_V2 =
            "{\"version\":\"2.0.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";

    // Same primary column and geometry as GEO_A, but with an explicit CRS where GEO_A has none.
    private static final String GEO_WITH_CRS =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"crs\":{\"type\":\"GeographicCRS\",\"name\":\"WGS 84\"},\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";

    // An EPSG CRS: the format arguments are its name and its code.
    private static final String GEO_EPSG =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"crs\":{\"type\":\"GeographicCRS\",\"name\":\"%s\",\"id\":{\"authority\":\"EPSG\",\"code\":%d}},\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";

    // Same primary column and geometry as GEO_A, but encoded as native "point" rather than "WKB".
    private static final String GEO_POINT_ENCODING =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"point\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";

    // Only the primary "geometry" column.
    private static final String GEO_ONLY_GEOMETRY =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]}}}";

    // Adds a second column "geometry2" alongside the primary one.
    private static final String GEO_TWO_COLUMNS =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,0,10,10]},\"geometry2\":{\"encoding\":\"WKB\",\"geometry_types\":[\"LineString\"],\"bbox\":[1,1,2,2]}}}";

    // bbox JSON [xmin, ymin, xmax, ymax] = [170, -5, -170, 5]: xmin > xmax marks an antimeridian-wrapping box.
    private static final String GEO_WRAPPING =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[170,-5,-170,5]}}}";

    // A normal, non-wrapping box near the equator.
    private static final String GEO_NORMAL =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[0,-2,10,8]}}}";

    // A bbox with an xmin overflowing a double: it parses as positive infinity.
    private static final String GEO_WITH_AN_INFINITE_BOUND =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"],\"bbox\":[1e999,0,110,10]}}}";

    // The primary "geometry" column without a bbox.
    private static final String GEO_WITHOUT_BBOX =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[\"Point\"]}}}";

    // The primary "geometry" column with an empty geometry_types list.
    private static final String GEO_NO_TYPES =
            "{\"version\":\"1.1.0\",\"primary_column\":\"geometry\",\"columns\":{\"geometry\":{\"encoding\":\"WKB\",\"geometry_types\":[],\"bbox\":[0,0,10,10]}}}";

    @Test
    void unionsBboxAndGeometryTypes() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata b = GeoParquetMetadata.parse(GEO_B);
        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(a, b));
        assertThat(merged).isPresent();
        BoundingBox bbox = merged.get().columns().get("geometry").bbox().orElseThrow();
        assertThat(bbox.xmin()).isZero();
        assertThat(bbox.ymin()).isZero();
        assertThat(bbox.xmax()).isEqualTo(20);
        assertThat(bbox.ymax()).isEqualTo(20);
        assertThat(merged.get().columns().get("geometry").geometryTypes())
                .containsExactlyInAnyOrder("Point", "LineString");
    }

    @Test
    void preservesV2VersionSubtype() {
        GeoParquetMetadata v2 = GeoParquetMetadata.parse(GEO_V2);
        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(v2));
        assertThat(merged).isPresent();
        assertThat(merged.get()).isInstanceOf(GeoParquetMetadata.V2.class);
        assertThat(merged.get().version()).isEqualTo("2.0.0");
    }

    @Test
    void emptyInputIsEmpty() {
        assertThat(GeoMetadataAggregator.aggregate(List.of())).isEmpty();
    }

    @Test
    void filesWithoutGeoMetadataAloneAggregateToNothing() {
        List<FileGeoMetadata> files = List.of(withoutGeo("a.parquet", "geometry"), withoutGeo("b.parquet", "geometry"));
        assertThat(GeoMetadataAggregator.aggregate(files)).isEmpty();
    }

    @Test
    void fileWithoutGeoIsUnknown() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);

        Optional<GeoParquetMetadata> merged =
                GeoMetadataAggregator.aggregate(List.of(withGeo("a.parquet", a), withoutGeo("b.parquet", "geometry")));

        GeoColumn geometry = merged.orElseThrow().columns().get("geometry");
        assertThat(geometry.bbox()).isEmpty();
        assertThat(geometry.geometryTypes()).isEmpty();
    }

    // GeoParquet reads an empty geometry_types list as unknown.
    @Test
    void emptyTypesAreUnknown() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata noTypes = GeoParquetMetadata.parse(GEO_NO_TYPES);

        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(a, noTypes));

        assertThat(merged.orElseThrow().columns().get("geometry").geometryTypes())
                .isEmpty();
    }

    // The second file holds geometry2 physically but its geo metadata leaves it out.
    @Test
    void undeclaredColumnIsUnknown() {
        GeoParquetMetadata twoColumns = GeoParquetMetadata.parse(GEO_TWO_COLUMNS);
        GeoParquetMetadata onlyGeometry = GeoParquetMetadata.parse(GEO_ONLY_GEOMETRY);
        FileGeoMetadata undeclared = new FileGeoMetadata(
                "b.parquet",
                schema(List.of(binaryColumn("geometry", null), binaryColumn("geometry2", null))),
                Optional.of(onlyGeometry));

        Optional<GeoParquetMetadata> merged =
                GeoMetadataAggregator.aggregate(List.of(withGeo("a.parquet", twoColumns), undeclared));

        assertThat(merged.orElseThrow().columns().get("geometry2").geometryTypes())
                .isEmpty();
    }

    @Test
    void fileWithoutColumnKeepsTypes() {
        GeoParquetMetadata twoColumns = GeoParquetMetadata.parse(GEO_TWO_COLUMNS);
        GeoParquetMetadata onlyGeometry = GeoParquetMetadata.parse(GEO_ONLY_GEOMETRY);

        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(twoColumns, onlyGeometry));

        assertThat(merged.orElseThrow().columns().get("geometry2").geometryTypes())
                .containsExactly("LineString");
    }

    @Test
    void plainFileKeepsTypes() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);

        Optional<GeoParquetMetadata> merged =
                GeoMetadataAggregator.aggregate(List.of(withoutGeo("plain.parquet", "value"), withGeo("a.parquet", a)));

        assertThat(merged.orElseThrow().columns().get("geometry").geometryTypes())
                .containsExactly("Point");
    }

    @Test
    void fileWithoutTheColumnKeepsBbox() {
        GeoParquetMetadata onlyGeometry = GeoParquetMetadata.parse(GEO_ONLY_GEOMETRY);
        GeoParquetMetadata twoColumns = GeoParquetMetadata.parse(GEO_TWO_COLUMNS);

        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(twoColumns, onlyGeometry));

        assertThat(merged.orElseThrow().columns().get("geometry2").bbox())
                .hasValueSatisfying(bbox -> assertThat(bbox.xmax()).isEqualTo(2));
    }

    @Test
    void plainFileKeepsBbox() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);

        Optional<GeoParquetMetadata> merged =
                GeoMetadataAggregator.aggregate(List.of(withoutGeo("plain.parquet", "value"), withGeo("a.parquet", a)));

        assertThat(merged.orElseThrow().columns().get("geometry").bbox()).isPresent();
    }

    /** A declared bbox with an infinite bound proves nothing about its file, like a missing one. */
    @Test
    void aFileDeclaringABboxWithAnInfiniteBoundLeavesTheBboxUnknown() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata infiniteBound = GeoParquetMetadata.parse(GEO_WITH_AN_INFINITE_BOUND);

        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(a, infiniteBound));

        assertThat(merged.orElseThrow().columns().get("geometry").bbox()).isEmpty();
    }

    @Test
    void aFileWithoutABboxLeavesTheBboxUnknown() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata withoutBbox = GeoParquetMetadata.parse(GEO_WITHOUT_BBOX);

        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(a, withoutBbox));

        assertThat(merged.orElseThrow().columns().get("geometry").bbox()).isEmpty();
    }

    @Test
    void rejectsDisagreeingPrimaryColumn() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata other = GeoParquetMetadata.parse(GEO_OTHER_PRIMARY);
        List<FileGeoMetadata> disagreeing = eachFile(a, other);
        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo metadata has primary column 'geometry' in 'file-0.parquet'"
                        + " and primary column 'geom' in 'file-1.parquet'");
    }

    @Test
    void rejectsDisagreeingCrs() {
        GeoParquetMetadata noCrs = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata withCrs = GeoParquetMetadata.parse(GEO_WITH_CRS);
        List<FileGeoMetadata> disagreeing = eachFile(noCrs, withCrs);
        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has crs absent in 'file-0.parquet'"
                        + " and crs WGS 84 in 'file-1.parquet'");
    }

    @Test
    void unionsColumnSetAcrossFiles() {
        GeoParquetMetadata onlyGeometry = GeoParquetMetadata.parse(GEO_ONLY_GEOMETRY);
        GeoParquetMetadata twoColumns = GeoParquetMetadata.parse(GEO_TWO_COLUMNS);
        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(onlyGeometry, twoColumns));
        assertThat(merged).isPresent();
        assertThat(merged.get().columns()).containsKeys("geometry", "geometry2");
    }

    @Test
    void wrappingBoxYieldsFullLongitudeSuperset() {
        GeoParquetMetadata wrapping = GeoParquetMetadata.parse(GEO_WRAPPING);
        GeoParquetMetadata normal = GeoParquetMetadata.parse(GEO_NORMAL);
        Optional<GeoParquetMetadata> merged = GeoMetadataAggregator.aggregate(eachFile(wrapping, normal));
        assertThat(merged).isPresent();
        BoundingBox bbox = merged.get().columns().get("geometry").bbox().orElseThrow();
        assertThat(bbox.xmin()).isEqualTo(-180);
        assertThat(bbox.xmax()).isEqualTo(180);
        assertThat(bbox.ymin()).isEqualTo(-5);
        assertThat(bbox.ymax()).isEqualTo(8);
    }

    @Test
    void rejectsDisagreeingEncoding() {
        GeoParquetMetadata wkb = GeoParquetMetadata.parse(GEO_A);
        GeoParquetMetadata point = GeoParquetMetadata.parse(GEO_POINT_ENCODING);
        List<FileGeoMetadata> disagreeing = eachFile(wkb, point);
        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has encoding WKB in 'file-0.parquet'"
                        + " and encoding point in 'file-1.parquet'");
    }

    // The reader turns the edges of the geo metadata into a Geometry or Geography annotation of the column.
    @Test
    void rejectsDisagreeingEdges() {
        GeoParquetMetadata a = GeoParquetMetadata.parse(GEO_A);
        LogicalType geography = new LogicalType.Geography(Optional.empty(), Optional.empty());
        ParquetSchema spherical = schema(List.of(binaryColumn("geometry", geography)));
        List<FileGeoMetadata> disagreeing = List.of(
                withGeo("planar.parquet", a), new FileGeoMetadata("spherical.parquet", spherical, Optional.of(a)));

        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has edges planar in 'planar.parquet'"
                        + " and edges spherical in 'spherical.parquet'");
    }

    // GeoParquet 2.0 files may hold the CRS in the annotation of the column only.
    @Test
    void rejectsCrsOfAnnotations() {
        List<FileGeoMetadata> disagreeing = List.of(
                withoutGeo("a.parquet", "geometry", geometryIn(new ParquetCrs.Srid(4326))),
                withoutGeo("b.parquet", "geometry", geometryIn(new ParquetCrs.Srid(3857))));

        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has crs srid:4326 in 'a.parquet' and crs srid:3857 in 'b.parquet'");
    }

    @Test
    void rejectsJsonAgainstNativeCrs() {
        GeoParquetMetadata withCrs = GeoParquetMetadata.parse(GEO_WITH_CRS);
        LogicalType epsg3857 = geometryIn(new ParquetCrs.AuthorityCode("EPSG", "3857"));
        List<FileGeoMetadata> disagreeing =
                List.of(withGeo("json.parquet", withCrs), withoutGeo("native.parquet", "geometry", epsg3857));

        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has crs WGS 84 in 'json.parquet'"
                        + " and crs EPSG:3857 in 'native.parquet'");
    }

    // A native annotation without a CRS hides the CRS of the geo metadata, read by GeoTools.
    @Test
    void rejectsJsonCrsBehindAnnotation() {
        ParquetSchema withoutCrs =
                schema(List.of(binaryColumn("geometry", new LogicalType.Geometry(Optional.empty()))));
        GeoParquetMetadata wgs84 = GeoParquetMetadata.parse(GEO_EPSG.formatted("WGS 84", 4326));
        GeoParquetMetadata webMercator = GeoParquetMetadata.parse(GEO_EPSG.formatted("WGS 84 / Pseudo-Mercator", 3857));
        List<FileGeoMetadata> disagreeing = List.of(
                new FileGeoMetadata("a.parquet", withoutCrs, Optional.of(wgs84)),
                new FileGeoMetadata("b.parquet", withoutCrs, Optional.of(webMercator)));

        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has crs EPSG:4326 in 'a.parquet' and crs EPSG:3857 in 'b.parquet'");
    }

    @Test
    void sameCrsIdOtherDefinition() {
        GeoParquetMetadata first = GeoParquetMetadata.parse(GEO_EPSG.formatted("WGS 84", 4326));
        GeoParquetMetadata other = GeoParquetMetadata.parse(GEO_EPSG.formatted("WGS 1984", 4326));
        List<FileGeoMetadata> disagreeing = eachFile(first, other);

        assertThatThrownBy(() -> GeoMetadataAggregator.aggregate(disagreeing))
                .isInstanceOf(ParquetSchemaException.class)
                .hasMessage("geo column 'geometry' has crs EPSG:4326 in 'file-0.parquet'"
                        + " and crs EPSG:4326 in 'file-1.parquet'; the two definitions of the crs differ");
    }

    /** One entry per file, each file named {@code file-<index>.parquet} and holding the columns of its geo metadata. */
    private static List<FileGeoMetadata> eachFile(GeoParquetMetadata... files) {
        List<FileGeoMetadata> perFile = new ArrayList<>(files.length);
        for (int index = 0; index < files.length; index++) {
            perFile.add(withGeo("file-" + index + ".parquet", files[index]));
        }
        return perFile;
    }

    /** A file holding the columns of {@code geo}, annotated with their CRS and edges as the reader does. */
    private static FileGeoMetadata withGeo(String location, GeoParquetMetadata geo) {
        List<SchemaNode> children = new ArrayList<>();
        for (Map.Entry<String, GeoColumn> column : geo.columns().entrySet()) {
            children.add(binaryColumn(column.getKey(), annotationOf(column.getValue())));
        }
        return new FileGeoMetadata(location, schema(children), Optional.of(geo));
    }

    private static LogicalType annotationOf(GeoColumn column) {
        Optional<ParquetCrs> crs = column.crs().nativeCrs();
        boolean spherical = column.edges().filter("spherical"::equalsIgnoreCase).isPresent();
        if (spherical) {
            return new LogicalType.Geography(crs, Optional.empty());
        }
        return new LogicalType.Geometry(crs);
    }

    /** A file without geo metadata, holding {@code column} annotated with {@code annotation} unless it is null. */
    private static FileGeoMetadata withoutGeo(String location, String column, LogicalType annotation) {
        ParquetSchema schema = schema(List.of(binaryColumn(column, annotation)));
        return new FileGeoMetadata(location, schema, Optional.empty());
    }

    private static FileGeoMetadata withoutGeo(String location, String column) {
        return withoutGeo(location, column, null);
    }

    private static LogicalType geometryIn(ParquetCrs crs) {
        return new LogicalType.Geometry(Optional.of(crs));
    }

    private static SchemaNode binaryColumn(String name, LogicalType annotation) {
        return new SchemaNode.Primitive(
                name,
                Repetition.OPTIONAL,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.ofNullable(annotation),
                0);
    }

    private static ParquetSchema schema(List<SchemaNode> children) {
        return new ParquetSchema(new SchemaNode.Group("schema", Repetition.REQUIRED, children, Optional.empty(), 0));
    }
}
