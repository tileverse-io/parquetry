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
package io.tileverse.parquetry.geotools.parquet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.geotools.api.data.DataStore;
import org.geotools.api.data.DataStoreFinder;
import org.geotools.api.data.Parameter;
import org.geotools.api.data.Query;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.data.simple.SimpleFeatureIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.util.SetSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.tileverse.parquetry.data.ReadStrategy;
import io.tileverse.parquetry.geotools.data.CatalogDataStore;
import io.tileverse.parquetry.geotools.data.NestedFixtures;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.testkit.TestCorpus;

class GeoParquetDataStoreFactoryTest {

    private static final String CORPUS_FILE = "geoparquet/examples/example.parquet";

    private static final String ALLTYPES_FILE = "parquet-testing/data/alltypes_plain.parquet";

    private static final int ALLTYPES_ROWS = 8;

    private static int corpusRows;

    @BeforeAll
    static void countCorpusRows(@TempDir Path dir) throws Exception {
        Path file = TestCorpus.extractFile(CORPUS_FILE, dir);
        DataStore store = openStore(file.toUri().toString(), Map.of());
        try {
            corpusRows = featureCount(store, store.getTypeNames()[0]);
        } finally {
            store.dispose();
        }
    }

    @Test
    void datastoreFinderOpensAGeoParquetFile(@TempDir Path dir) throws Exception {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);

        Map<String, Object> params = new HashMap<>();
        params.put("geoparquet", file.toUri().toString());

        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.canProcess(params)).isTrue();

        DataStore store = DataStoreFinder.getDataStore(params);
        assertThat(store).isInstanceOf(CatalogDataStore.class);
        try {
            assertThat(store.getTypeNames()).hasSize(1);
        } finally {
            store.dispose();
        }
    }

    @Test
    void canProcessRequiresOwnUriKey() {
        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.canProcess(Map.of("geoparquet", "file:///tmp/x.parquet")))
                .isTrue();
        assertThat(factory.canProcess(Map.of("uri", "file:///tmp/x.parquet"))).isFalse();
        assertThat(factory.canProcess(Map.of("stac-geoparquet", "file:///tmp/catalog.json")))
                .isFalse();
        assertThat(factory.canProcess(Map.of("iceberg", "file:///tmp/wh"))).isFalse();
    }

    @Test
    void availableByDefault() {
        assertThat(new GeoParquetDataStoreFactory().isAvailable()).isTrue();
    }

    @Test
    @SetSystemProperty(key = "parquetry.geotools.geoparquet.disabled", value = "true")
    void systemPropertyDisablesTheFactory() {
        assertThat(new GeoParquetDataStoreFactory().isAvailable()).isFalse();
    }

    @Test
    void exposesOptionalFidParameter() {
        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.getParametersInfo())
                .anySatisfy(param -> assertThat(param.key).isEqualTo("fid"));
    }

    @ParameterizedTest
    @MethodSource("uriClassifications")
    void classifiesSingleFileVersusContainer(String uri, boolean singleFile) {
        assertThat(GeoParquetDataStoreFactory.isSingleFileUri(URI.create(uri)))
                .as(uri)
                .isEqualTo(singleFile);
    }

    /**
     * A single-object URI (plain {@code .parquet}, no glob) opens directly by key; a directory or glob is listed. The
     * distinction matters over HTTP and other list-less backends, where only the direct path resolves.
     */
    static Stream<Arguments> uriClassifications() {
        return Stream.of(
                arguments("file:///data/place.parquet", true),
                arguments("http://host.docker.internal:9191/2024-08-20/place.parquet", true),
                arguments("s3://bucket/dir/PLACE.PARQUET", true),
                arguments("http://host/place.parquet?X-Amz-Signature=sig", true),
                arguments("file:///data/part-%5B12%5D.parquet", true),
                arguments("file:///data/a%2Ab.parquet", true),
                arguments("file:///data/ne/", false),
                arguments("file:///data/ne", false),
                arguments("file:///data/ne/*.parquet", false),
                arguments("file:///data/ne/**/*.parquet", false),
                arguments("s3://bucket/ne/", false));
    }

    @Test
    void exposesOptionalLayerGroupingParameter() {
        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.getParametersInfo()).anySatisfy(param -> {
            assertThat(param.key).isEqualTo("layer-grouping");
            assertThat(param.required).isFalse();
            @SuppressWarnings("unchecked")
            List<String> options = (List<String>) param.metadata.get(Parameter.OPTIONS);
            assertThat(options).containsExactlyInAnyOrder("merged", "file", "partition");
            // GeoServer's store edit page sorts the options in place; an immutable list breaks the page
            assertThatCode(() -> options.sort(null)).doesNotThrowAnyException();
        });
    }

    @Test
    void exposesOptionalReadStrategyParameter() {
        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.getParametersInfo()).anySatisfy(param -> {
            assertThat(param.key).isEqualTo("read-strategy");
            assertThat(param.required).isFalse();
            @SuppressWarnings("unchecked")
            List<String> options = (List<String>) param.metadata.get(Parameter.OPTIONS);
            assertThat(options).containsExactlyInAnyOrder("single-pass", "staged");
            assertThatCode(() -> options.sort(null)).doesNotThrowAnyException();
        });
    }

    @Test
    void readStrategyDefaultsToSinglePassAndCanEnableStaged(@TempDir Path dir) throws Exception {
        Path file = TestCorpus.extractFile(CORPUS_FILE, dir);

        DataStore defaultStore = openStore(file.toUri().toString(), Map.of());
        try {
            assertThat(((CatalogDataStore) defaultStore).readStrategy()).isEqualTo(ReadStrategy.SINGLE_PASS);
        } finally {
            defaultStore.dispose();
        }

        DataStore stagedStore = openStore(file.toUri().toString(), Map.of("read-strategy", "staged"));
        try {
            assertThat(((CatalogDataStore) stagedStore).readStrategy()).isEqualTo(ReadStrategy.STAGED);
        } finally {
            stagedStore.dispose();
        }
    }

    @Test
    void rejectsUnknownReadStrategy(@TempDir Path dir) {
        assertThatThrownBy(() -> openStore(dir.toUri().toString(), Map.of("read-strategy", "adaptive")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("read-strategy")
                .hasMessageContaining("adaptive")
                .hasMessageContaining("single-pass")
                .hasMessageContaining("staged");
    }

    @Test
    void rejectsUnknownLayerGroupingValue(@TempDir Path dir) {
        Map<String, Object> params = new HashMap<>();
        params.put("geoparquet", dir.toUri().toString());
        params.put("layer-grouping", "both");

        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThatThrownBy(() -> factory.createDataStore(params))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("layer-grouping")
                .hasMessageContaining("both")
                .hasMessageContaining("merged")
                .hasMessageContaining("file")
                .hasMessageContaining("partition");
    }

    @Test
    void exposesPartitionDepthParameter() {
        GeoParquetDataStoreFactory factory = new GeoParquetDataStoreFactory();
        assertThat(factory.getParametersInfo()).anySatisfy(param -> {
            assertThat(param.key).isEqualTo("partition-depth");
            assertThat(param.type).isEqualTo(Integer.class);
            assertThat(param.required).isFalse();
        });
    }

    @Test
    void partitionOpensOneLayerPerLevel(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store = openStore(release.toUri().toString(), Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).containsExactly("theme_a_type_x", "theme_a_type_y", "theme_b_type_z");
            assertThat(((CatalogDataStore) store).catalog().capabilities().enumeratesDatasets())
                    .isTrue();
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionDepthMergesLevels(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store =
                openStore(release.toUri().toString(), Map.of("layer-grouping", "partition", "partition-depth", 1));
        try {
            assertThat(store.getTypeNames()).containsExactly("theme_a", "theme_b");
            SimpleFeatureType themeA = store.getSchema("theme_a");
            assertThat(themeA.getDescriptor("theme")).isNotNull();
            assertThat(themeA.getDescriptor("type")).isNotNull();
            assertThat(featureCount(store, "theme_a")).isEqualTo(2 * corpusRows);
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionDepthZero(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store =
                openStore(release.toUri().toString(), Map.of("layer-grouping", "partition", "partition-depth", 0));
        try {
            assertThat(store.getTypeNames()).containsExactly("release");
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionDepthAsText(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);
        String uri = release.toUri().toString();

        DataStore store = openStore(uri, Map.of("layer-grouping", "partition", "partition-depth", "1"));
        try {
            assertThat(store.getTypeNames()).containsExactly("theme_a", "theme_b");
        } finally {
            store.dispose();
        }
        assertThatThrownBy(() -> openStore(uri, Map.of("layer-grouping", "partition", "partition-depth", "abc")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("partition-depth");
    }

    @Test
    void rejectsNegativePartitionDepth(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        Map<String, Object> extra = Map.of("layer-grouping", "partition", "partition-depth", -1);
        assertThatThrownBy(() -> openStore(release.toUri().toString(), extra))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("partition-depth")
                .hasMessageContaining("-1");
    }

    @ParameterizedTest
    @MethodSource("partitionGlobs")
    void partitionAcceptsGlobs(String glob, List<String> typeNames, @TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store = openStore(release.toUri() + glob, Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).containsExactlyElementsOf(typeNames);
        } finally {
            store.dispose();
        }
    }

    static Stream<Arguments> partitionGlobs() {
        List<String> allTypeNames = List.of("theme_a_type_x", "theme_a_type_y", "theme_b_type_z");
        return Stream.of(
                arguments("**/*.parquet", allTypeNames),
                arguments("theme=a/**/*.parquet", List.of("theme_a_type_x", "theme_a_type_y")),
                arguments("theme=*/**/*.parquet", allTypeNames));
    }

    @ParameterizedTest
    @MethodSource("unsupportedPartitionGlobs")
    void partitionRejectsOtherGlobs(String glob, @TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        Map<String, Object> extra = Map.of("layer-grouping", "partition");
        assertThatThrownBy(() -> openStore(release.toUri() + glob, extra))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("'*' and '**'");
    }

    static Stream<String> unsupportedPartitionGlobs() {
        return Stream.of("theme=?/*.parquet", "[ab]/*.parquet", "{a,b}/*.parquet");
    }

    @Test
    void partitionDirWithoutSlash(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);
        String uri = release.toUri().toString();
        String withoutSlash = uri.substring(0, uri.length() - 1);

        DataStore store = openStore(withoutSlash, Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).containsExactly("theme_a_type_x", "theme_a_type_y", "theme_b_type_z");
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionNamesSingleFile(@TempDir Path dir) throws Exception {
        Path example = TestCorpus.extractFile(CORPUS_FILE, dir);
        Path file = Files.copy(example, dir.resolve("ne_110m-admin_0.parquet"));

        DataStore store = openStore(file.toUri().toString(), Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).containsExactly("ne_110m_admin_0");
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionDepthIgnoredByMerged(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store = openStore(release.toUri().toString(), Map.of("partition-depth", 1));
        try {
            assertThat(store.getTypeNames()).hasSize(1);
        } finally {
            store.dispose();
        }
    }

    @Test
    void mergedOpensRecursiveGlob(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);

        DataStore store = openStore(release.toUri() + "**/*.parquet", Map.of());
        try {
            assertThat(store.getTypeNames()).hasSize(1);
            assertThat(featureCount(store, store.getTypeNames()[0])).isEqualTo(3 * corpusRows);
        } finally {
            store.dispose();
        }
    }

    @ParameterizedTest
    @MethodSource("listingContainers")
    void listingContainerDropsGlob(String uri, String container) {
        assertThat(GeoParquetDataStoreFactory.listingContainer(URI.create(uri))).isEqualTo(URI.create(container));
    }

    /** The container of a directory URI is the directory itself; the container of a glob URI stops before the glob. */
    static Stream<Arguments> listingContainers() {
        return Stream.of(
                arguments("file:///data/ne/", "file:///data/ne/"),
                arguments("file:///data/ne", "file:///data/ne"),
                arguments("file:///data/ne/*.parquet", "file:///data/ne/"),
                arguments("file:///data/ne/**/*.parquet", "file:///data/ne/"),
                arguments("s3://bucket/ne/*.parquet", "s3://bucket/ne/"),
                arguments("s3://b/r/theme=*/**/*", "s3://b/r/"),
                arguments("file:///d/my%20data/*.parquet", "file:///d/my%20data/"),
                arguments("data/*.parquet", "data/"));
    }

    @ParameterizedTest
    @MethodSource("listingPatterns")
    void listingPatternKeepsGlob(String uri, String pattern) {
        assertThat(GeoParquetDataStoreFactory.listingPattern(URI.create(uri))).isEqualTo(pattern);
    }

    static Stream<Arguments> listingPatterns() {
        return Stream.of(
                arguments("file:///data/ne/", "**/*.parquet"),
                arguments("file:///data/ne", "**/*.parquet"),
                arguments("file:///d/ne/**/*.parquet", "**/*.parquet"),
                arguments("s3://b/r/theme=*/**/*", "theme=*/**/*"),
                arguments("file:///d/x/*/my%20data/*.parquet", "*/my data/*.parquet"),
                arguments("s3://b/r/*/a+b/*.parquet", "*/a+b/*.parquet"),
                arguments("data/*.parquet", "*.parquet"));
    }

    @Test
    void partitionAcceptsIpv6Host() throws IOException {
        URI uri = GeoParquetDataStoreFactory.parsePartitionUri("http://[::1]/a.parquet");
        assertThat(uri.getHost()).isEqualTo("[::1]");
    }

    @Test
    void partitionAcceptsPresignedFile() throws IOException {
        String presigned = "https://host/release/a.parquet?X-Amz-Signature=abc";
        URI uri = GeoParquetDataStoreFactory.parsePartitionUri(presigned);
        assertThat(uri.getRawQuery()).isEqualTo("X-Amz-Signature=abc");
    }

    @Test
    void partitionQueryMayHoldBrackets() throws IOException {
        String file = "https://host/release/a.parquet?ids[]=1#part[0]";
        URI uri = GeoParquetDataStoreFactory.parsePartitionUri(file);
        assertThat(uri.getRawQuery()).isEqualTo("ids[]=1");
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://host/release/part-?[0-9].parquet", "https://host/release/part-?{a,b}.parquet"})
    void partitionRejectsQuestionGlobs(String glob) {
        assertThatThrownBy(() -> GeoParquetDataStoreFactory.parsePartitionUri(glob))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("'*' and '**'");
    }

    // The listing matches the decoded pattern, where an escaped pattern character is no longer a literal.
    @ParameterizedTest
    @ValueSource(strings = {"file:///data/part-%5B12%5D*.parquet", "file:///data/part-%3F*.parquet"})
    void partitionRejectsEscapedGlobs(String glob) {
        assertThatThrownBy(() -> GeoParquetDataStoreFactory.parsePartitionUri(glob))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("'*' and '**'");
    }

    @Test
    void partitionKeepsEscapedFolder() throws IOException {
        URI uri = GeoParquetDataStoreFactory.parsePartitionUri("file:///data/dir%5B1%5D/*.parquet");
        assertThat(GeoParquetDataStoreFactory.listingContainer(uri)).isEqualTo(URI.create("file:///data/dir%5B1%5D/"));
    }

    // The URI of the file escapes the brackets of its name: they are not a pattern.
    @Test
    void opensFileNamedWithBrackets(@TempDir Path dir) throws Exception {
        Path example = TestCorpus.extractFile(CORPUS_FILE, dir);
        Path file = Files.copy(example, dir.resolve("ne[1].parquet"));

        DataStore store = openStore(file.toUri().toString(), Map.of());
        try {
            assertThat(store.getTypeNames()).hasSize(1);
            assertThat(featureCount(store, store.getTypeNames()[0])).isEqualTo(corpusRows);
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionRejectsQueryOnGlob() {
        String glob = "https://host/release/**/*.parquet?X-Amz-Signature=abc";
        assertThatThrownBy(() -> GeoParquetDataStoreFactory.parsePartitionUri(glob))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("'*' and '**'");
    }

    @Test
    void mergedGlobUnderSpacedFolder(@TempDir Path dir) throws Exception {
        Path storeDir = twoFileStoreDir(Files.createDirectory(dir.resolve("my data")));

        DataStore store = openStore(storeDir.toUri() + "*.parquet", Map.of());
        try {
            assertThat(store.getTypeNames()).hasSize(1);
            assertThat(featureCount(store, store.getTypeNames()[0])).isEqualTo(2 * corpusRows);
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionGlobUnderSpacedFolder(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(Files.createDirectory(dir.resolve("my data")));

        DataStore store = openStore(release.toUri() + "**/*.parquet", Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).containsExactly("theme_a_type_x", "theme_a_type_y", "theme_b_type_z");
        } finally {
            store.dispose();
        }
    }

    @Test
    void depthZeroUnderSpacedFolder(@TempDir Path dir) throws Exception {
        Path example = TestCorpus.extractFile(CORPUS_FILE, dir);
        Path myData = Files.createDirectory(dir.resolve("my data"));
        Path partition = Files.createDirectories(myData.resolve("theme=a"));
        Files.copy(example, partition.resolve("1.parquet"));

        Map<String, Object> extra = Map.of("layer-grouping", "partition", "partition-depth", 0);
        DataStore store = openStore(myData.toUri().toString(), extra);
        try {
            assertThat(store.getTypeNames()).containsExactly("my_data");
        } finally {
            store.dispose();
        }
    }

    // The folder with a space lies after the first glob character: the listing pattern must match it decoded
    @Test
    void mergedDecodesEscapedPattern(@TempDir Path dir) throws Exception {
        Path example = TestCorpus.extractFile(CORPUS_FILE, dir);
        Path folder = Files.createDirectories(dir.resolve("store/x/my data"));
        Files.copy(example, folder.resolve("1.parquet"));
        Path storeDir = dir.resolve("store");

        DataStore store = openStore(storeDir.toUri() + "*/my%20data/*.parquet", Map.of());
        try {
            assertThat(featureCount(store, store.getTypeNames()[0])).isEqualTo(corpusRows);
        } finally {
            store.dispose();
        }
    }

    @Test
    void directoryWithFileLayersOpensOneLayerPerFile(@TempDir Path dir) throws Exception {
        Path storeDir = twoFileStoreDir(dir);

        Map<String, Object> params = new HashMap<>();
        params.put("geoparquet", storeDir.toUri().toString());
        params.put("layer-grouping", "file");

        DataStore store = new GeoParquetDataStoreFactory().createDataStore(params);
        try {
            assertThat(store.getTypeNames()).containsExactly("countries", "rivers");
            assertThat(((CatalogDataStore) store).catalog().capabilities().enumeratesDatasets())
                    .isTrue();
        } finally {
            store.dispose();
        }
    }

    @Test
    void directoryDefaultsToMergedLayer(@TempDir Path dir) throws Exception {
        Path storeDir = twoFileStoreDir(dir);

        Map<String, Object> params = new HashMap<>();
        params.put("geoparquet", storeDir.toUri().toString());

        DataStore store = new GeoParquetDataStoreFactory().createDataStore(params);
        try {
            assertThat(store.getTypeNames()).hasSize(1);
            assertThat(((CatalogDataStore) store).catalog().capabilities().enumeratesDatasets())
                    .isFalse();
        } finally {
            store.dispose();
        }
    }

    @Test
    void singleFileUriIgnoresLayersParam(@TempDir Path dir) throws Exception {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);

        Map<String, Object> params = new HashMap<>();
        params.put("geoparquet", file.toUri().toString());
        params.put("layer-grouping", "file");

        DataStore store = new GeoParquetDataStoreFactory().createDataStore(params);
        try {
            assertThat(store.getTypeNames()).hasSize(1);
            assertThat(((CatalogDataStore) store).catalog().capabilities().enumeratesDatasets())
                    .isFalse();
        } finally {
            store.dispose();
        }
    }

    @Test
    void partitionLayerReadsNested(@TempDir Path dir) throws Exception {
        Path release = nestedHiveStoreDir(dir);

        DataStore store = openStore(release.toUri().toString(), Map.of("layer-grouping", "partition"));
        try {
            Map<Integer, SimpleFeature> byId = featuresById(store, "theme_a_type_x");
            assertThat(byId).containsOnlyKeys(1, 2, 3);
            assertAcmeWithKeys(byId.get(1));
        } finally {
            store.dispose();
        }
    }

    @Test
    void mergedBelowKeysReadsNested(@TempDir Path dir) throws Exception {
        Path partition = nestedHiveStoreDir(dir).resolve("theme=a").resolve("type=x");

        DataStore store = openStore(partition.toUri().toString(), Map.of());
        try {
            Map<Integer, SimpleFeature> byId = featuresById(store, store.getTypeNames()[0]);
            assertThat(byId).containsOnlyKeys(1, 2, 3);
            assertAcmeWithKeys(byId.get(1));
        } finally {
            store.dispose();
        }
    }

    @Test
    void mergedUnionsUnrelatedFiles(@TempDir Path dir) throws Exception {
        Path storeDir = Files.createDirectory(dir.resolve("store"));
        Files.copy(TestCorpus.extractFile(CORPUS_FILE, dir), storeDir.resolve("countries.parquet"));
        Files.copy(TestCorpus.extractFile(ALLTYPES_FILE, dir), storeDir.resolve("types.parquet"));

        DataStore store = openStore(storeDir.toUri().toString(), Map.of());
        try {
            String typeName = store.getTypeNames()[0];
            SimpleFeatureType schema = store.getSchema(typeName);
            assertThat(schema.getDescriptor("continent")).isNotNull();
            assertThat(schema.getDescriptor("bool_col")).isNotNull();
            assertThat(schema.getGeometryDescriptor()).isNotNull();

            List<SimpleFeature> features = features(store, typeName);
            assertThat(features).hasSize(corpusRows + ALLTYPES_ROWS);
            assertThat(features)
                    .filteredOn(feature -> feature.getAttribute("bool_col") == null)
                    .hasSize(corpusRows)
                    .allSatisfy(country ->
                            assertThat(country.getAttribute("continent")).isNotNull());
            assertThat(features)
                    .filteredOn(feature -> feature.getAttribute("bool_col") != null)
                    .hasSize(ALLTYPES_ROWS)
                    .allSatisfy(row -> assertThat(row.getAttribute("continent")).isNull())
                    .allSatisfy(row -> assertThat(row.getDefaultGeometry()).isNull());
        } finally {
            store.dispose();
        }
    }

    @ParameterizedTest
    @MethodSource("storeHints")
    void conflictAddsStoreHint(String layerGrouping, String hint, @TempDir Path dir) throws Exception {
        Path partition = Files.createDirectories(dir.resolve("release").resolve("theme=a"));
        writeIds(partition.resolve("1.parquet"), "1");
        writeIds(partition.resolve("2.parquet"), "'one'");

        DataStore store = openStore(dir.resolve("release").toUri().toString(), Map.of("layer-grouping", layerGrouping));
        try {
            String typeName = store.getTypeNames()[0];
            assertThatThrownBy(() -> store.getSchema(typeName))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("column 'id'")
                    .hasMessageContaining(hint);
        } finally {
            store.dispose();
        }
    }

    static Stream<Arguments> storeHints() {
        return Stream.of(
                arguments("merged", "; to publish each file as its own layer, set 'layer-grouping' to 'file'"),
                arguments(
                        "partition",
                        "; a deeper 'partition-depth', or a store with 'layer-grouping=file' at the folder of these"
                                + " files, publishes them as separate layers"));
    }

    // A glob matching all files lists the files of other formats too: such a file is its own layer.
    @Test
    void otherFileNamedOnFirstUse(@TempDir Path dir) throws Exception {
        Path release = hiveStoreDir(dir);
        Files.writeString(release.resolve("download.sh"), "#!/bin/sh\necho download\n");

        DataStore store = openStore(release.toUri() + "**/*", Map.of("layer-grouping", "partition"));
        try {
            assertThat(store.getTypeNames()).contains("download.sh");
            assertThatThrownBy(() -> store.getSchema("download.sh")).hasMessageContaining("download.sh");
        } finally {
            store.dispose();
        }
    }

    /** Writes one row with the column {@code id} set to the DuckDB literal {@code idLiteral}. */
    private static void writeIds(Path target, String idLiteral) throws SQLException {
        String quotedPath = target.toString().replace("'", "''");
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = conn.createStatement()) {
            statement.execute("COPY (SELECT " + idLiteral + " AS id) TO '" + quotedPath + "' (FORMAT PARQUET)");
        }
    }

    private static List<SimpleFeature> features(DataStore store, String typeName) throws IOException {
        List<SimpleFeature> features = new ArrayList<>();
        try (SimpleFeatureIterator iterator =
                store.getFeatureSource(typeName).getFeatures().features()) {
            while (iterator.hasNext()) {
                features.add(iterator.next());
            }
        }
        return features;
    }

    /** The nested sample of {@link NestedFixtures} as {@code release/theme=a/type=x/1.parquet}. */
    private static Path nestedHiveStoreDir(Path dir) throws Exception {
        Path release = Files.createDirectory(dir.resolve("release"));
        Path folder = Files.createDirectories(release.resolve("theme=a").resolve("type=x"));
        NestedFixtures.writeSample(folder.resolve("1.parquet"));
        return release;
    }

    private static Map<Integer, SimpleFeature> featuresById(DataStore store, String typeName) throws IOException {
        Map<Integer, SimpleFeature> byId = new LinkedHashMap<>();
        try (SimpleFeatureIterator features =
                store.getFeatureSource(typeName).getFeatures().features()) {
            while (features.hasNext()) {
                SimpleFeature feature = features.next();
                byId.put((Integer) feature.getAttribute("id"), feature);
            }
        }
        return byId;
    }

    private static void assertAcmeWithKeys(SimpleFeature acme) {
        assertThat(acme.getAttribute("brand"))
                .asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("name", "Acme");
        assertThat(acme.getAttribute("addresses"))
                .asInstanceOf(InstanceOfAssertFactories.LIST)
                .hasSize(2)
                .first()
                .asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("locality", "NYC")
                .containsEntry("postcode", "10001");
        assertThat(acme.getAttribute("tags"))
                .asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("k1", "v1");
        assertThat(acme.getAttribute("theme")).isEqualTo("a");
        assertThat(acme.getAttribute("type")).isEqualTo("x");
    }

    /**
     * A Hive tree {@code release/theme=a/type=x}, {@code release/theme=a/type=y} and {@code release/theme=b/type=z},
     * each folder holding a copy of the corpus file.
     */
    private static Path hiveStoreDir(Path dir) throws IOException {
        Path example = TestCorpus.extractFile(CORPUS_FILE, dir);
        Path release = Files.createDirectory(dir.resolve("release"));
        for (String partition : List.of("theme=a/type=x", "theme=a/type=y", "theme=b/type=z")) {
            Path folder = Files.createDirectories(release.resolve(partition));
            Files.copy(example, folder.resolve("1.parquet"));
        }
        return release;
    }

    private static DataStore openStore(String uri, Map<String, Object> extraParams) throws IOException {
        Map<String, Object> params = new HashMap<>(extraParams);
        params.put("geoparquet", uri);
        return new GeoParquetDataStoreFactory().createDataStore(params);
    }

    private static int featureCount(DataStore store, String typeName) throws IOException {
        return store.getFeatureSource(typeName).getCount(Query.ALL);
    }

    /** A directory of two same-schema GeoParquet files named {@code countries.parquet} and {@code rivers.parquet}. */
    private static Path twoFileStoreDir(Path dir) throws Exception {
        Path example = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);
        Path storeDir = Files.createDirectory(dir.resolve("store"));
        Files.copy(example, storeDir.resolve("countries.parquet"));
        Files.copy(example, storeDir.resolve("rivers.parquet"));
        return storeDir;
    }
}
