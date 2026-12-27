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
import static org.assertj.core.api.Assertions.within;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.geotools.api.data.FeatureReader;
import org.geotools.api.data.Query;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.GeometryDescriptor;
import org.geotools.api.filter.FilterFactory;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.factory.CommonFactoryFinder;
import org.geotools.referencing.CRS;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.io.WKTReader;

import io.tileverse.parquetry.catalog.CatalogOptions;
import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.geotools.parquet.GeoParquetDataStore;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.testkit.TestCorpus;

class GeoParquetReadIT {

    private static final FilterFactory FF = CommonFactoryFinder.getFilterFactory();

    // The geo metadata of a WKB column named geometry in EPSG:4326, declaring the geometry types given as JSON.
    private static final String GEO_DECLARING = """
            {"version":"1.1.0","primary_column":"geometry","columns":{"geometry":{"encoding":"WKB",\
            "geometry_types":%s,"crs":{"type":"GeographicCRS","name":"WGS 84",\
            "id":{"authority":"EPSG","code":4326}}}}}""";

    @Test
    void readsEveryFeatureWithGeometryAndAttributes(@TempDir Path dir) throws Exception {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);
        FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.file(file),
                CatalogOptions.builder().datasetName("example").build());
        try (CatalogDataStore store = new GeoParquetDataStore(catalog)) {
            CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("example");
            int expected = fs.getCount(Query.ALL);

            int seen = 0;
            try (FeatureReader<SimpleFeatureType, SimpleFeature> reader = fs.getReader(Query.ALL)) {
                while (reader.hasNext()) {
                    SimpleFeature f = reader.next();
                    assertThat(f.getDefaultGeometry()).isInstanceOf(Geometry.class);
                    assertThat(f.getAttribute("name")).isInstanceOf(String.class);
                    seen++;
                }
            }
            assertThat(seen).isEqualTo(expected);
        }
    }

    // The file declares ["Polygon", "MultiPolygon"]; Tanzania is a Polygon in it.
    @Test
    void promotesExamplePolygons(@TempDir Path dir) throws Exception {
        try (CatalogDataStore store = openExample(dir)) {
            CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("example");

            assertThat(fs.getSchema().getGeometryDescriptor().getType().getBinding())
                    .isEqualTo(MultiPolygon.class);
            assertPromoted(geometriesByName(fs, Query.ALL));
        }
    }

    @Test
    void retypedQueryPromotes(@TempDir Path dir) throws Exception {
        try (CatalogDataStore store = openExample(dir)) {
            CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("example");
            String geometryName = fs.getSchema().getGeometryDescriptor().getLocalName();
            Query query = new Query("example");
            query.setPropertyNames("name", geometryName);

            assertPromoted(geometriesByName(fs, query));
        }
    }

    @Test
    void promotionKeepsSrid(@TempDir Path dir) throws Exception {
        Path file = writeDeclaring(
                dir,
                "[\"Polygon\",\"MultiPolygon\"]",
                "POLYGON ((0 0, 1 0, 1 1, 0 0))",
                "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)))");

        List<Geometry> geometries = readGeometries(file);

        assertThat(geometries).hasSize(2).allSatisfy(geometry -> {
            assertThat(geometry).isInstanceOf(MultiPolygon.class);
            assertThat(geometry.getSRID()).isEqualTo(4326);
        });
    }

    // GeoTools reprojects outside the store and rebuilds each feature with the type of the layer.
    @Test
    void reprojectionKeepsType(@TempDir Path dir) throws Exception {
        Path file = writeDeclaring(
                dir,
                "[\"Polygon\",\"MultiPolygon\"]",
                "POLYGON ((10 50, 11 50, 11 51, 10 50))",
                "MULTIPOLYGON (((10 50, 11 50, 11 51, 10 50)), ((20 50, 21 50, 21 51, 20 50)))");
        CoordinateReferenceSystem webMercator = CRS.decode("EPSG:3857");
        Query query = new Query("declared");
        query.setCoordinateSystemReproject(webMercator);

        try (CatalogDataStore store = openDeclared(file)) {
            CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("declared");
            GeometryDescriptor reprojected = fs.getFeatures(query).getSchema().getGeometryDescriptor();
            List<Geometry> geometries = readGeometries(fs, query);

            assertThat(reprojected.getType().getBinding()).isEqualTo(MultiPolygon.class);
            assertThat(reprojected.getCoordinateReferenceSystem()).isEqualTo(webMercator);
            assertThat(geometries).allSatisfy(geometry -> {
                assertThat(geometry).isInstanceOf(MultiPolygon.class);
                assertThat(geometry.getCoordinate().getX()).isCloseTo(1113194.908, within(0.001));
                assertThat(geometry.getCoordinate().getY()).isCloseTo(6446275.841, within(0.001));
            });
            assertThat(geometries).extracting(Geometry::getNumGeometries).containsExactlyInAnyOrder(1, 2);
        }
    }

    // The file declares Point and holds a MultiPoint: the row keeps its geometry.
    @Test
    void mismatchKeepsGeometry(@TempDir Path dir) throws Exception {
        Path file = writeDeclaring(dir, "[\"Point\"]", "MULTIPOINT ((1 1), (2 2))");

        List<Geometry> geometries = readGeometries(file);

        assertThat(geometries).singleElement().isInstanceOf(MultiPoint.class);
        assertThat(geometries.get(0).getNumGeometries()).isEqualTo(2);
    }

    // A residual filter on name makes the store read name and drop it from the output.
    @Test
    void retypeKeepsMismatch(@TempDir Path dir) throws Exception {
        Path file = writeDeclaring(dir, "[\"Point\"]", "MULTIPOINT ((1 1), (2 2))");
        Query query = new Query("declared", FF.like(FF.property("name"), "row*", "*", "?", "\\"));
        query.setPropertyNames("geometry");

        List<Geometry> geometries = readGeometries(file, query);

        assertThat(geometries).singleElement().isInstanceOf(MultiPoint.class);
    }

    // GeoServer opens a feature source per request.
    @Test
    void mismatchWarnsOnce(@TempDir Path dir) throws Exception {
        Path file = writeDeclaring(dir, "[\"Point\"]", "MULTIPOINT ((1 1), (2 2))");
        List<LogRecord> warnings = new ArrayList<>();
        Handler handler = recordingHandler(warnings);
        Logger logger = Logger.getLogger(GeometryConformance.class.getName());
        logger.addHandler(handler);
        try (CatalogDataStore store = openDeclared(file)) {
            for (int request = 0; request < 3; request++) {
                CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("declared");
                readGeometries(fs, Query.ALL);
            }
        } finally {
            logger.removeHandler(handler);
        }
        assertThat(warnings).hasSize(1);
    }

    private static Handler recordingHandler(List<LogRecord> records) {
        return new Handler() {
            @Override
            public void publish(LogRecord logRecord) {
                if (logRecord.getLevel() == Level.WARNING) {
                    records.add(logRecord);
                }
            }

            @Override
            public void flush() {
                // nothing buffered
            }

            @Override
            public void close() {
                // nothing to release
            }
        };
    }

    private static List<Geometry> readGeometries(Path file) throws IOException {
        return readGeometries(file, Query.ALL);
    }

    private static List<Geometry> readGeometries(Path file, Query query) throws IOException {
        try (CatalogDataStore store = openDeclared(file)) {
            return readGeometries((CatalogFeatureSource) store.getFeatureSource("declared"), query);
        }
    }

    private static List<Geometry> readGeometries(CatalogFeatureSource fs, Query query) throws IOException {
        List<Geometry> geometries = new ArrayList<>();
        try (FeatureReader<SimpleFeatureType, SimpleFeature> reader = fs.getReader(query)) {
            while (reader.hasNext()) {
                geometries.add((Geometry) reader.next().getDefaultGeometry());
            }
        }
        return geometries;
    }

    private static CatalogDataStore openDeclared(Path file) {
        FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.file(file),
                CatalogOptions.builder().datasetName("declared").build());
        return new GeoParquetDataStore(catalog);
    }

    /** Writes one row per WKT geometry, with geo metadata declaring {@code typesJson} whatever the rows hold. */
    private static Path writeDeclaring(Path dir, String typesJson, String... wkts) throws Exception {
        Path file = dir.resolve("declared.parquet");
        WKTReader wktReader = new WKTReader();
        WKBWriter wkbWriter = new WKBWriter();
        List<String> rows = new ArrayList<>();
        for (int id = 0; id < wkts.length; id++) {
            String hex = WKBWriter.toHex(wkbWriter.write(wktReader.read(wkts[id])));
            rows.add("SELECT " + id + " AS id, 'row-" + id + "' AS name, from_hex('" + hex + "') AS geometry");
        }
        String geo = GEO_DECLARING.formatted(typesJson);
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:");
                Statement stmt = conn.createStatement()) {
            stmt.execute("COPY (" + String.join(" UNION ALL ", rows) + ") TO '" + NestedFixtures.sqlPath(file)
                    + "' (FORMAT PARQUET, KV_METADATA {geo: '" + geo + "'})");
        }
        return file;
    }

    private static void assertPromoted(Map<String, Geometry> geometries) {
        assertThat(geometries.values())
                .isNotEmpty()
                .allSatisfy(g -> assertThat(g).isInstanceOf(MultiPolygon.class));
        assertThat(geometries.get("Tanzania").getNumGeometries()).isEqualTo(1);
    }

    private static Map<String, Geometry> geometriesByName(CatalogFeatureSource fs, Query query) throws IOException {
        Map<String, Geometry> byName = new HashMap<>();
        try (FeatureReader<SimpleFeatureType, SimpleFeature> reader = fs.getReader(query)) {
            while (reader.hasNext()) {
                SimpleFeature feature = reader.next();
                byName.put((String) feature.getAttribute("name"), (Geometry) feature.getDefaultGeometry());
            }
        }
        return byName;
    }

    private static CatalogDataStore openExample(Path dir) throws IOException {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);
        FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.file(file),
                CatalogOptions.builder().datasetName("example").build());
        return new GeoParquetDataStore(catalog);
    }
}
