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
package io.tileverse.parquetry.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.tileverse.parquetry.columnar.ParquetRecordBatch;
import io.tileverse.parquetry.data.ParquetFileReader;
import io.tileverse.parquetry.data.ReadOptions;
import io.tileverse.parquetry.data.WriteOptions.GeoParquetMetadataMode;
import io.tileverse.parquetry.dataset.DatasetCapabilities;
import io.tileverse.parquetry.dataset.GeoParquetDataset;
import io.tileverse.parquetry.dataset.ParquetDataset;
import io.tileverse.parquetry.dataset.ParquetSource;
import io.tileverse.parquetry.dataset.explain.DatasetExplainPlan;
import io.tileverse.parquetry.dataset.explain.FileExplain;
import io.tileverse.parquetry.dataset.explain.Outcome;
import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.format.BoundingBox;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.format.ParquetFormatException;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.io.FileEntry;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoColumn;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;
import io.tileverse.parquetry.testkit.TestCorpus;
import io.tileverse.parquetry.testsupport.CorpusFixtures;
import io.tileverse.parquetry.testsupport.FlatLongParquet;
import io.tileverse.parquetry.testsupport.PlainRecords;
import io.tileverse.parquetry.testsupport.PointParquet;

class FilesetCatalogTest {

    private static final Path FILE = CorpusFixtures.parquetTestingData().resolve("alltypes_plain.parquet");

    private static final Schema NESTED_SCHEMA = new Schema.Parser().parse("""
            {"type":"record","name":"Row","fields":[
              {"name":"id","type":"int"},
              {"name":"brand","type":{"type":"record","name":"Brand","fields":[
                {"name":"name","type":"string"},
                {"name":"rank","type":"int"}]}},
              {"name":"tags","type":{"type":"array","items":"string"}},
              {"name":"addresses","type":{"type":"array","items":{"type":"record","name":"Address","fields":[
                {"name":"locality","type":"string"},
                {"name":"postcode","type":"string"}]}}},
              {"name":"attributes","type":{"type":"map","values":"string"}}
            ]}""");

    private static final Schema FILE_A = new Schema.Parser().parse("""
            {"type":"record","name":"A","fields":[
              {"name":"id","type":"int"},
              {"name":"name","type":"string"}
            ]}""");

    private static final Schema FILE_B = new Schema.Parser().parse("""
            {"type":"record","name":"B","fields":[
              {"name":"id","type":"long"},
              {"name":"name","type":"string"},
              {"name":"score","type":"double"},
              {"name":"tags","type":{"type":"array","items":"string"}},
              {"name":"props","type":{"type":"record","name":"Props","fields":[
                {"name":"a","type":"int"},
                {"name":"b","type":"string"}]}},
              {"name":"attrs","type":{"type":"map","values":"string"}}
            ]}""");

    private static final Schema FILE_C = new Schema.Parser().parse("""
            {"type":"record","name":"C","fields":[
              {"name":"name","type":"string"},
              {"name":"flag","type":"boolean"}
            ]}""");

    private static final Schema ORDERED = new Schema.Parser().parse("""
            {"type":"record","name":"Ordered","fields":[
              {"name":"id","type":"int"},
              {"name":"props","type":{"type":"record","name":"Props","fields":[
                {"name":"a","type":"int"},
                {"name":"b","type":"string"}]}},
              {"name":"name","type":"string"}
            ]}""");

    private static final Schema SWAPPED = new Schema.Parser().parse("""
            {"type":"record","name":"Swapped","fields":[
              {"name":"name","type":"string"},
              {"name":"props","type":{"type":"record","name":"Props","fields":[
                {"name":"a","type":"int"},
                {"name":"b","type":"string"}]}},
              {"name":"id","type":"int"}
            ]}""");

    private static final Schema TEXT_ID = new Schema.Parser().parse("""
            {"type":"record","name":"TextId","fields":[
              {"name":"id","type":"string"}
            ]}""");

    private long singleFileRowCount() {
        try (ByteRangeSource src = ByteRangeSource.ofFile(FILE)) {
            return ParquetSource.open(src).count();
        }
    }

    @Test
    void singleFileDatasetReadsSchemaAndCount(@TempDir Path dir) throws Exception {
        Path only = dir.resolve("alltypes_plain.parquet");
        Files.copy(FILE, only);

        try (FilesetCatalog catalog = FilesetCatalog.open(FileSource.file(only), CatalogOptions.defaults())) {
            assertThat(catalog.datasets()).containsExactly("alltypes_plain");
            ParquetDataset ds = catalog.dataset("alltypes_plain");
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(singleFileRowCount());
        }
    }

    @Test
    void flatDirectoryConcatenatesSameSchemaFiles(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        Files.copy(FILE, dir.resolve("b.parquet"));

        try (FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.directory(dir, "*.parquet"),
                CatalogOptions.builder().datasetName("places").build())) {

            assertThat(catalog.datasets()).containsExactly("places");
            ParquetDataset ds = catalog.dataset("places");
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(2 * singleFileRowCount());
        }
    }

    @Test
    void flatDirectoryOfPartsIsOneDataset(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("part-0.parquet"));
        Files.copy(FILE, dir.resolve("part-1.parquet"));

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            assertThat(catalog.datasets()).hasSize(1);
            assertThat(catalog.capabilities().enumeratesDatasets()).isFalse();
        }
    }

    @Test
    void mergedOpenReadsNoFileUntilDatasetAccess(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        Files.copy(FILE, dir.resolve("b.parquet"));
        CountingFileSource source = new CountingFileSource(dir, List.of("a.parquet", "b.parquet"));

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            assertThat(catalog.datasets()).containsExactly("places");
            assertThat(source.totalOpens()).isZero();

            ParquetDataset first = catalog.dataset("places");
            assertThat(source.openCount("a.parquet")).isEqualTo(1);
            assertThat(source.openCount("b.parquet")).isEqualTo(1);

            assertThat(catalog.dataset("places")).isSameAs(first);
            assertThat(source.totalOpens()).isEqualTo(2);
        }
        assertThat(source.allOpenedSourcesClosed()).isTrue();
    }

    @Test
    void mergedDatasetResolutionReadsFootersConcurrently(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        OverlapRequiringFileSource source =
                new OverlapRequiringFileSource(dir, names, OverlapRequiringFileSource.Phase.FIRST_READ);

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(3 * singleFileRowCount());
        }
    }

    @Test
    void mergedDatasetResolutionOpensByteSourcesConcurrently(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        OverlapRequiringFileSource source =
                new OverlapRequiringFileSource(dir, names, OverlapRequiringFileSource.Phase.OPEN);

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(3 * singleFileRowCount());
        }
    }

    @Test
    void footerFailureAfterSchemaMismatchStillReportsTheMismatch(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        writeTextIdFile(dir.resolve("b.parquet"), 2);
        Files.write(dir.resolve("c.parquet"), new byte[64]);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("a.parquet")
                    .hasMessageContaining("b.parquet");
        }
    }

    @Test
    void firstCorruptFileInListingOrderIsReported(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        Files.write(dir.resolve("b.parquet"), new byte[] {1, 2, 3});
        Files.write(dir.resolve("c.parquet"), new byte[64]);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetFormatException.class)
                    .hasMessageContaining("b.parquet")
                    .hasMessageContaining("too small");
        }
    }

    @Test
    void failedOpenClosesEverySiblingSource(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source = new FaultInjectingFileSource(dir, names, Set.of("b.parquet"), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            assertThatThrownBy(() -> catalog.dataset("places"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("injected open failure: b.parquet");
            assertThat(source.allOpenedSourcesClosed()).isTrue();
        }
    }

    @Test
    void firstFailedOpenInListingOrderIsReported(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source =
                new FaultInjectingFileSource(dir, names, Set.of("b.parquet", "c.parquet"), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            assertThatThrownBy(() -> catalog.dataset("places"))
                    .hasMessageContaining("injected open failure: b.parquet");
            assertThat(source.allOpenedSourcesClosed()).isTrue();
        }
    }

    @Test
    void openErrorClosesEverySiblingSource(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source =
                new FaultInjectingFileSource(dir, names, Set.of(), Set.of("b.parquet"), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            assertThatThrownBy(() -> catalog.dataset("places"))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("injected open error: b.parquet");
            assertThat(source.allOpenedSourcesClosed()).isTrue();
        }
    }

    @Test
    void interruptedResolutionClosesEveryOpenedSource(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source = new FaultInjectingFileSource(dir, names, Set.of(), Set.of("c.parquet"));

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            Thread resolver = Thread.ofPlatform().start(() -> {
                try {
                    catalog.dataset("places");
                } catch (Throwable failure) {
                    thrown.set(failure);
                }
            });
            waitUntil(() -> source.openedCount() == 2);
            resolver.interrupt();
            resolver.join(Duration.ofSeconds(10).toMillis());

            assertThat(resolver.isAlive()).isFalse();
            assertThat(thrown.get()).isInstanceOf(UncheckedIOException.class);
            assertThat(source.allOpenedSourcesClosed()).isTrue();
        } finally {
            source.releaseBlockedOpens();
        }
    }

    // S2925: the awaited state is reached by another thread; the poll is deadline-bounded and yields between checks.
    @SuppressWarnings("java:S2925")
    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not reached within 10s");
            }
            Thread.sleep(10);
        }
    }

    @Test
    void unfilteredCountAnswersFromGatheredStatisticsWithoutReadingFiles(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source = new FaultInjectingFileSource(dir, names, Set.of(), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");
            long readsAfterResolution = source.totalReads();

            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(3 * singleFileRowCount());
            assertThat(source.totalReads()).isEqualTo(readsAfterResolution);
        }
    }

    @Test
    void filteredQueriesDecodeSurvivorFootersPerCall(@TempDir Path dir) throws Exception {
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        for (String name : names) {
            Files.copy(FILE, dir.resolve(name));
        }
        FaultInjectingFileSource source = new FaultInjectingFileSource(dir, names, Set.of(), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(
                source, CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");
            Predicate filtered = Pred.col("id").gtEq(0);

            long first = ds.count(filtered, ReadOptions.DEFAULTS);
            long readsAfterFirst = source.totalReads();
            long second = ds.count(filtered, ReadOptions.DEFAULTS);

            assertThat(second).isEqualTo(first);
            // The dataset retains no per-file readers: each filtered query re-reads the survivors' footers.
            assertThat(source.totalReads()).isGreaterThan(readsAfterFirst);
        }
    }

    @Test
    void typeConflictFailsAtFirstUse(@TempDir Path dir) throws Exception {
        writeFileA(dir.resolve("a.parquet"), 1);
        writeTextIdFile(dir.resolve("b.parquet"), 1);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("column 'id'")
                    .hasMessageContaining("a.parquet")
                    .hasMessageContaining("b.parquet");
        }
    }

    @Test
    void unionOfColumnsBySchema(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(topLevelNames(ds.schema()))
                    .containsExactly("id", "name", "score", "tags", "props", "attrs", "flag");
            SchemaNode id = ds.schema().find(ColumnPath.of("id")).orElseThrow();
            assertThat(((SchemaNode.Primitive) id).kind()).isEqualTo(PrimitiveKind.INT64);
        }
    }

    @Test
    void missingColumnsReadAsNull(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);

            assertThat(rows).hasSize(9);
            assertThat(countAll(ds)).isEqualTo(9);
            assertThat(rowNamed(rows, "a1"))
                    .containsEntry("score", null)
                    .containsEntry("tags", null)
                    .containsEntry("props", null)
                    .containsEntry("attrs", null)
                    .containsEntry("flag", null);
            assertThat(rowNamed(rows, "b1"))
                    .containsEntry("id", 101L)
                    .containsEntry("score", 1.5)
                    .containsEntry("tags", List.of(utf8Hex("t1")))
                    .containsEntry("props", Map.of("a", 1, "b", utf8Hex("p1")))
                    .containsEntry("attrs", Map.of(utf8Hex("k"), utf8Hex("v1")))
                    .containsEntry("flag", null);
            assertThat(rowNamed(rows, "c1")).containsEntry("id", null).containsEntry("flag", false);
        }
    }

    @Test
    void widenedColumnReadsAsLong(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);

            assertThat(rowNamed(rows, "a0").get("id")).isEqualTo(0L);
            assertThat(rowNamed(rows, "a1").get("id")).isEqualTo(1L);
        }
    }

    @Test
    void batchesShareTheUnionSchema(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<String> expected = topLevelNames(ds.schema());
            Map<String, ParquetSchema> schemaByFirstName = batchSchemasByFirstName(ds, Projection.ALL);

            assertThat(schemaByFirstName).hasSize(3);
            assertThat(schemaByFirstName.values())
                    .allSatisfy(schema -> assertThat(topLevelNames(schema)).isEqualTo(expected));
            ParquetSchema fileA = schemaByFirstName.get(utf8Hex("a0"));
            SchemaNode id = fileA.find(ColumnPath.of("id")).orElseThrow();
            assertThat(((SchemaNode.Primitive) id).kind()).isEqualTo(PrimitiveKind.INT64);
            for (String missing : List.of("score", "tags", "props", "attrs", "flag")) {
                ColumnPath column = ColumnPath.of(missing);
                SchemaNode datasetNode = ds.schema().find(column).orElseThrow();
                SchemaNode batchNode = fileA.find(column).orElseThrow();
                assertThat(withoutFieldId(batchNode)).isEqualTo(withoutFieldId(datasetNode));
            }
        }
    }

    @Test
    void reorderedFileReadsInUnionOrder(@TempDir Path dir) throws Exception {
        writeOrderedFile(dir.resolve("a.parquet"), 2);
        writeSwappedFile(dir.resolve("b.parquet"), 3);
        Projection idAndName = Projection.ofPhysical(List.of(ColumnPath.of("id"), ColumnPath.of("name")));

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<String> expected = List.of("id", "props", "name");

            assertThat(topLevelNames(ds.schema())).isEqualTo(expected);
            assertThat(batchSchemasByFirstName(ds, Projection.ALL).values())
                    .hasSize(2)
                    .allSatisfy(schema -> assertThat(topLevelNames(schema)).isEqualTo(expected));
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);
            assertThat(rows)
                    .hasSize(5)
                    .allSatisfy(row -> assertThat(List.copyOf(row.keySet())).isEqualTo(expected));
            assertThat(rowNamed(rows, "s1"))
                    .containsEntry("id", 11)
                    .containsEntry("props", Map.of("a", 1, "b", utf8Hex("p1")));
            assertThat(batchSchemasByFirstName(ds, idAndName).values())
                    .allSatisfy(schema -> assertThat(topLevelNames(schema)).containsExactly("id", "name"));
            assertThat(rows(ds, idAndName))
                    .hasSize(5)
                    .allSatisfy(row -> assertThat(List.copyOf(row.keySet())).containsExactly("id", "name"));
        }
    }

    @Test
    void projectionOfMissingColumns(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Projection scoreAndTags = Projection.ofPhysical(List.of(ColumnPath.of("score"), ColumnPath.of("tags")));

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<Map<String, Object>> rows = rows(ds, scoreAndTags);

            assertThat(rows).hasSize(9).allSatisfy(row -> assertThat(row).containsOnlyKeys("score", "tags"));
            assertThat(rows).filteredOn(row -> row.get("score") == null).hasSize(2 + 4);
            assertThat(batchRows(ds, scoreAndTags)).containsExactlyInAnyOrderElementsOf(rows);
        }
    }

    @Test
    void unknownProjectedColumnFails(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Projection withTypo = Projection.ofPhysical(List.of(ColumnPath.of("name"), ColumnPath.of("nmae")));

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThatThrownBy(() -> rows(ds, withTypo))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("unknown column(s): nmae");
            assertThatThrownBy(() -> batchRows(ds, withTypo)).isInstanceOf(ParquetSchemaException.class);
            assertThatThrownBy(() -> ds.explain(Predicate.ALWAYS_TRUE, withTypo, ReadOptions.DEFAULTS))
                    .isInstanceOf(ParquetSchemaException.class);
        }
    }

    // A file missing from the projected columns cannot honor a rename or a constant like a file holding them.
    @ParameterizedTest
    @MethodSource("nonPlainColumns")
    void nonPlainProjectionFails(Projection.Column column, @TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Projection projection = Projection.of(new LinkedHashSet<>(List.of(column)));

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThatThrownBy(() -> rows(ds, projection))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("'label'");
            assertThatThrownBy(() -> batchRows(ds, projection)).isInstanceOf(ParquetSchemaException.class);
            assertThatThrownBy(() -> ds.explain(Predicate.ALWAYS_TRUE, projection, ReadOptions.DEFAULTS))
                    .isInstanceOf(ParquetSchemaException.class);
        }
    }

    static Stream<Projection.Column> nonPlainColumns() {
        ColumnPath label = ColumnPath.of("label");
        return Stream.of(
                new Projection.Column.Physical(label, ColumnPath.of("name")),
                new Projection.Column.Constant(label, new Value.StringVal("x")),
                new Projection.Column.Null(label, new Value.StringVal("")),
                new Projection.Column.RowPosition(label, 0L));
    }

    @Test
    void uniformLayerIsNotShaped(@TempDir Path dir) throws Exception {
        writeFileA(dir.resolve("a.parquet"), 2);
        writeFileA(dir.resolve("b.parquet"), 3);
        ParquetSchema fileSchema;
        try (ByteRangeSource source = ByteRangeSource.ofFile(dir.resolve("a.parquet"))) {
            fileSchema = ParquetSource.open(source).schema();
        }

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(batchSchemas(ds)).hasSize(2).containsOnly(fileSchema);
        }
    }

    // The reader presents a repeated field outside a list as a list, which reads as null where it is missing.
    @Test
    void missingLegacyListReadsAsNull(@TempDir Path dir) throws Exception {
        writeRepeatedValuesFile(dir.resolve("a.parquet"));
        writeFileA(dir.resolve("b.parquet"), 1);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);

            assertThat(rowNamed(rows, "r1")).containsEntry("values", List.of(1, 2));
            assertThat(rowNamed(rows, "a0")).containsEntry("values", null);
        }
    }

    @Test
    void missingShreddedVariantFails(@TempDir Path dir) throws Exception {
        TestCorpus.extractFile("parquet-testing/shredded_variant/case-004.parquet", dir);
        writeFileA(dir.resolve("plain.parquet"), 1);

        try (FilesetCatalog catalog = openMerged(dir)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessage("column 'var' is missing from 'plain.parquet', and its type cannot be read as null");
        }
    }

    @Test
    void unionPerPartition(@TempDir Path dir) throws Exception {
        writeFileA(partitionFile(dir, "theme=a/type=x/1.parquet"), 2);
        writeFileB(partitionFile(dir, "theme=a/type=y/1.parquet"), 3);
        FileSource source = FileSource.directory(dir, "**/*.parquet");
        Projection typeAndScore = Projection.ofPhysical(List.of(ColumnPath.of("type"), ColumnPath.of("score")));

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.of(1))) {
            ParquetDataset themeA = catalog.dataset("theme_a");
            List<Map<String, Object>> rows = rows(themeA, Projection.ALL);

            assertThat(topLevelNames(themeA.schema()))
                    .containsExactly("id", "name", "score", "tags", "props", "attrs", "theme", "type");
            assertThat(rows).hasSize(5);
            assertThat(rowNamed(rows, "a1"))
                    .containsEntry("theme", utf8Hex("a"))
                    .containsEntry("type", utf8Hex("x"))
                    .containsEntry("score", null)
                    .containsEntry("tags", null)
                    .containsEntry("props", null)
                    .containsEntry("attrs", null);
            assertThat(rows(themeA, typeAndScore))
                    .hasSize(5)
                    .filteredOn(row -> utf8Hex("x").equals(row.get("type")))
                    .hasSize(2)
                    .allSatisfy(row -> assertThat(row).containsEntry("score", null));
        }
    }

    @Test
    void equalityOnMissingColumnDropsFile(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Predicate scoreIs = Pred.col("score").eq(1.5);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            Map<String, FileExplain> files = explainedFiles(ds.explain(scoreIs, Projection.ALL, ReadOptions.DEFAULTS));

            assertThat(files.get("a.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(files.get("a.parquet").reason()).contains("score");
            assertThat(files.get("c.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(files.get("b.parquet").outcome()).isEqualTo(Outcome.KEEP);
            assertThat(rows(ds, scoreIs, Projection.ALL))
                    .extracting(row -> row.get("name"))
                    .containsExactly(utf8Hex("b1"));
        }
    }

    @Test
    void isNullKeepsFilesWithoutColumn(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Predicate noScore = Pred.col("score").isNull();
        Predicate withScore = Pred.col("score").isNotNull();

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            Map<String, FileExplain> files =
                    explainedFiles(ds.explain(withScore, Projection.ALL, ReadOptions.DEFAULTS));

            // The two rows of A and the four of C; B holds a score in each row.
            assertThat(ds.count(noScore, ReadOptions.DEFAULTS)).isEqualTo(6);
            assertThat(rows(ds, noScore, Projection.ALL)).hasSize(6);
            assertThat(ds.count(withScore, ReadOptions.DEFAULTS)).isEqualTo(3);
            assertThat(files.get("a.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(files.get("c.parquet").outcome()).isEqualTo(Outcome.SKIP);
        }
    }

    @Test
    void filterOnWidenedColumn(@TempDir Path dir) throws Exception {
        writeFileA(dir.resolve("a.parquet"), 4);
        writeFileB(dir.resolve("b.parquet"), 3);
        writeFileC(dir.resolve("c.parquet"), 4);
        Predicate aboveThousand = Pred.col("id").gt(1000L);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            Map<String, FileExplain> files =
                    explainedFiles(ds.explain(aboveThousand, Projection.ALL, ReadOptions.DEFAULTS));

            assertThat(rows(ds, Pred.col("id").eq(3L), Projection.ALL))
                    .extracting(row -> row.get("name"), row -> row.get("id"))
                    .containsExactly(tuple(utf8Hex("a3"), 3L));
            assertThat(rows(ds, Pred.col("id").eq(101L), Projection.ALL))
                    .extracting(row -> row.get("name"))
                    .containsExactly(utf8Hex("b1"));
            assertThat(ds.count(Pred.col("id").eq(3L), ReadOptions.DEFAULTS)).isEqualTo(1);
            assertThat(files.get("a.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(files.get("a.parquet").reason()).contains("id");
        }
    }

    @Test
    void nestedLeafOfMissingStruct(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Predicate propsA = Pred.col("props", "a").eq(1);

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            Map<String, FileExplain> files = explainedFiles(ds.explain(propsA, Projection.ALL, ReadOptions.DEFAULTS));

            assertThat(files.get("a.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(files.get("c.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(rows(ds, propsA, Projection.ALL))
                    .extracting(row -> row.get("name"))
                    .containsExactly(utf8Hex("b1"));
            assertThat(ds.count(propsA, ReadOptions.DEFAULTS)).isEqualTo(1);
        }
    }

    @Test
    void countOverUnion(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        List<String> names = List.of("a.parquet", "b.parquet", "c.parquet");
        FaultInjectingFileSource source = new FaultInjectingFileSource(dir, names, Set.of(), Set.of());

        try (FilesetCatalog catalog = FilesetCatalog.open(source, CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            long readsAfterBuild = source.totalReads();

            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(9);
            assertThat(ds.count(Pred.col("flag").isNull(), ReadOptions.DEFAULTS))
                    .isEqualTo(5);
            assertThat(source.totalReads()).isEqualTo(readsAfterBuild);
        }
    }

    // A projection naming a column missing from a file explains that file, with or without a filter.
    @Test
    void explainOverMissingColumn(@TempDir Path dir) throws Exception {
        writeUnionFiles(dir);
        Projection scoreOnly = Projection.ofPhysical(List.of(ColumnPath.of("score")));
        Predicate named = Pred.col("name").isNotNull();

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            DatasetExplainPlan unfiltered = ds.explain(Predicate.ALWAYS_TRUE, scoreOnly, ReadOptions.DEFAULTS);
            DatasetExplainPlan filtered = ds.explain(named, scoreOnly, ReadOptions.DEFAULTS);
            DatasetExplainPlan analyzed = ds.explainAnalyze(named, scoreOnly, ReadOptions.DEFAULTS);

            for (DatasetExplainPlan plan : List.of(unfiltered, filtered, analyzed)) {
                assertThat(plan.files())
                        .hasSize(3)
                        .allSatisfy(file -> assertThat(file.outcome()).isEqualTo(Outcome.KEEP));
            }
        }
    }

    @Test
    void spatialFilterOverMissingGeometry(@TempDir Path dir) throws Exception {
        FlatLongParquet.writeIntFile(dir.resolve("a-n.parquet"), "value", FlatLongParquet.longRange(0, 3));
        PointParquet.writePoints(
                dir.resolve("b-g1.parquet"), "geometry", GeoParquetMetadataMode.DUAL_V1_1_AND_V2_0, new double[][] {
                    {0, 0}, {10, 10}
                });
        PointParquet.writePoints(
                dir.resolve("c-g2.parquet"), "geometry", GeoParquetMetadataMode.DUAL_V1_1_AND_V2_0, new double[][] {
                    {100, 100}, {110, 110}
                });
        Predicate window = Pred.col("geometry").bboxIntersects(Bbox.of2d(-5, -5, 15, 15));

        try (FilesetCatalog catalog = openMerged(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, window, Projection.ALL))
                    .hasSize(2)
                    .allSatisfy(row -> assertThat(row).containsEntry("value", null));
            assertThat(ds.count(window, ReadOptions.DEFAULTS)).isEqualTo(2);
            assertThat(explainedFiles(ds.explain(window, Projection.ALL, ReadOptions.DEFAULTS))
                            .get("a-n.parquet")
                            .reason())
                    .isEqualTo("column 'geometry' is missing from the file");
            // A missing geometry is null: it matches neither the window nor its negation.
            assertThat(ds.count(Pred.not(window), ReadOptions.DEFAULTS)).isEqualTo(2);
        }
    }

    // The geo metadata of the dataset comes from the files with a geometry, whatever their place in the listing.
    @Test
    void firstFileWithoutGeometry(@TempDir Path dir) throws Exception {
        FlatLongParquet.writeIntFile(dir.resolve("a-n.parquet"), "value", FlatLongParquet.longRange(0, 3));
        PointParquet.writePoints(
                dir.resolve("b-g1.parquet"), "geometry", GeoParquetMetadataMode.DUAL_V1_1_AND_V2_0, new double[][] {
                    {0, 0}, {10, 10}
                });
        PointParquet.writePoints(
                dir.resolve("c-g2.parquet"), "geometry", GeoParquetMetadataMode.DUAL_V1_1_AND_V2_0, new double[][] {
                    {100, 100}, {110, 110}
                });

        try (FilesetCatalog catalog = openMerged(dir)) {
            GeoParquetDataset ds =
                    (GeoParquetDataset) catalog.dataset(catalog.datasets().get(0));
            GeoParquetMetadata geo = ds.geoMetadata().orElseThrow();
            GeoColumn geometry = geo.columns().get("geometry");

            assertThat(geo.primaryColumn()).isEqualTo("geometry");
            assertThat(geometry.crs().nativeCrs().orElseThrow().epsgCode()).hasValue(4326);
            BoundingBox bbox = geometry.bbox().orElseThrow();
            assertThat(List.of(bbox.xmin(), bbox.ymin(), bbox.xmax(), bbox.ymax()))
                    .containsExactly(0.0, 0.0, 110.0, 110.0);
            assertThat(ds.columnsNullInSomeFiles())
                    .containsOnly(
                            entry(ColumnPath.of("value"), "b-g1.parquet"),
                            entry(ColumnPath.of("geometry"), "a-n.parquet"),
                            entry(ColumnPath.of("bbox"), "a-n.parquet"));
        }
    }

    // GeoParquet 2.0 files may hold the CRS in the annotation of the column only.
    @Test
    void crsDisagreesAtFirstUse(@TempDir Path dir) throws Exception {
        double[][] points = {{0, 0}, {1, 1}};
        Optional<ParquetCrs> worldMercator = Optional.of(new ParquetCrs.Srid(3395));
        Optional<ParquetCrs> webMercator = Optional.of(new ParquetCrs.Srid(3857));
        PointParquet.writePointsWithoutGeoMetadata(dir.resolve("a.parquet"), "geometry", worldMercator, points);
        PointParquet.writePointsWithoutGeoMetadata(dir.resolve("b.parquet"), "geometry", webMercator, points);

        try (FilesetCatalog catalog = openMerged(dir)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessage(
                            "geo column 'geometry' has crs srid:3395 in 'a.parquet' and crs srid:3857 in 'b.parquet'");
        }
    }

    @Test
    void edgesDisagreeAtFirstUse(@TempDir Path dir) throws Exception {
        writePoints(dir.resolve("a.parquet"), geoMetadataWithEdges("planar"), 2);
        writePoints(dir.resolve("b.parquet"), geoMetadataWithEdges("spherical"), 2);

        try (FilesetCatalog catalog = openMerged(dir)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessage(
                            "geo column 'geometry' has edges planar in 'a.parquet' and edges spherical in 'b.parquet'");
        }
    }

    @Test
    void unknownDatasetNameRejected(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            assertThatThrownBy(() -> catalog.dataset("nope")).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void emptySourceRejected(@TempDir Path dir) {
        FileSource emptySource = FileSource.directory(dir, "*.parquet");
        CatalogOptions options = CatalogOptions.defaults();
        assertThatThrownBy(() -> FilesetCatalog.open(emptySource, options))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void emptySourceIsClosedBeforeRejecting() {
        ClosingSpyFileSource source = new ClosingSpyFileSource();
        CatalogOptions options = CatalogOptions.defaults();
        assertThatThrownBy(() -> FilesetCatalog.open(source, options)).isInstanceOf(IllegalArgumentException.class);
        assertThat(source.closed).isTrue();
    }

    @ParameterizedTest
    @MethodSource("openers")
    void listingFailureClosesSource(Function<FileSource, FilesetCatalog> opener) {
        UncheckedIOException failure = new UncheckedIOException(new IOException("listing failed"));
        ClosingSpyFileSource source = new ClosingSpyFileSource(failure);

        assertThatThrownBy(() -> opener.apply(source)).isSameAs(failure);
        assertThat(source.closed).isTrue();
    }

    static Stream<Named<Function<FileSource, FilesetCatalog>>> openers() {
        Function<FileSource, FilesetCatalog> merged = source -> FilesetCatalog.open(source, CatalogOptions.defaults());
        Function<FileSource, FilesetCatalog> perFile = FilesetCatalog::openPerFile;
        Function<FileSource, FilesetCatalog> perPartition =
                source -> FilesetCatalog.openPerPartition(source, OptionalInt.empty());
        return Stream.of(
                Named.of("open", merged), Named.of("openPerFile", perFile), Named.of("openPerPartition", perPartition));
    }

    /**
     * A {@link FileSource} over fixed entries, empty by default, that records whether it was closed. Given a failure,
     * its listing throws that failure.
     */
    private static final class ClosingSpyFileSource implements FileSource {

        private final List<FileEntry> entries;
        private final RuntimeException listingFailure;
        private boolean closed;

        ClosingSpyFileSource() {
            this(List.of());
        }

        ClosingSpyFileSource(List<FileEntry> entries) {
            this(entries, null);
        }

        ClosingSpyFileSource(RuntimeException listingFailure) {
            this(List.of(), listingFailure);
        }

        private ClosingSpyFileSource(List<FileEntry> entries, RuntimeException listingFailure) {
            this.entries = entries;
            this.listingFailure = listingFailure;
        }

        @Override
        public URI root() {
            return URI.create("memory:///empty");
        }

        @Override
        public Stream<FileEntry> list() {
            if (listingFailure != null) {
                throw listingFailure;
            }
            return entries.stream();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    @Test
    void multiFileNameDerivedFromDirectory(@TempDir Path parent) throws Exception {
        Path datasetDir = Files.createDirectory(parent.resolve("places"));
        Files.copy(FILE, datasetDir.resolve("a.parquet"));
        Files.copy(FILE, datasetDir.resolve("b.parquet"));

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(datasetDir, "*.parquet"), CatalogOptions.defaults())) {
            assertThat(catalog.datasets()).containsExactly("places");
            ParquetDataset ds = catalog.dataset("places");
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(2 * singleFileRowCount());
        }
    }

    @Test
    void closeReleasesSources(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        FilesetCatalog catalog = FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults());
        catalog.close();
        // A second close must not throw: every source was already released.
        assertThatCode(catalog::close).doesNotThrowAnyException();
    }

    @Test
    void hivePartitionPruningReturnsOnlyMatchingRows(@TempDir Path root) throws Exception {
        Path part2023 = Files.createDirectories(root.resolve("year=2023"));
        Path part2024 = Files.createDirectories(root.resolve("year=2024"));
        int rows2023 = 5;
        int rows2024 = 3;
        writeYearFile(part2023.resolve("a.parquet"), 2023, rows2023);
        writeYearFile(part2024.resolve("b.parquet"), 2024, rows2024);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(root, "**.parquet"), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            assertThat(ds.capabilities().partitionModel()).isEqualTo(DatasetCapabilities.PartitionModel.HIVE_PATH);

            Predicate year2024 = Pred.col("year").eq(2024);
            assertThat(ds.count(year2024, ReadOptions.DEFAULTS)).isEqualTo(rows2024);
        }
    }

    @Test
    void pathOnlyPartitionColumnIsSynthesized(@TempDir Path root) throws Exception {
        Path part2023 = Files.createDirectories(root.resolve("year=2023"));
        Path part2024 = Files.createDirectories(root.resolve("year=2024"));
        writeNoYearFile(part2023.resolve("a.parquet"), 4);
        writeNoYearFile(part2024.resolve("b.parquet"), 3);
        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(root, "**.parquet"), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            assertThat(ds.schema().leafColumns()).contains(ColumnPath.of("year"));
            assertThat(ds.capabilities().partitionModel()).isEqualTo(DatasetCapabilities.PartitionModel.HIVE_PATH);
            assertThat(ds.count(Pred.col("year").eq(2024L), ReadOptions.DEFAULTS))
                    .isEqualTo(3);
        }
    }

    @Test
    void partitionsBecomeDatasets(@TempDir Path dir) throws Exception {
        Path release = Files.createDirectory(dir.resolve("release"));
        writeNoYearFile(partitionFile(release, "theme=a/type=x/1.parquet"), 4);
        writeYearFile(partitionFile(release, "theme=a/type=y/1.parquet"), 2023, 3);
        writeNoYearFile(release.resolve("plain.parquet"), 2);
        FileSource source = FileSource.directory(release, "**/*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.empty())) {
            assertThat(catalog.datasets()).containsExactly("plain", "theme_a_type_x", "theme_a_type_y");
            assertThat(catalog.capabilities().enumeratesDatasets()).isTrue();
            assertThat(countAll(catalog.dataset("plain"))).isEqualTo(2);
            assertThat(countAll(catalog.dataset("theme_a_type_x"))).isEqualTo(4);
            assertThat(countAll(catalog.dataset("theme_a_type_y"))).isEqualTo(3);
            ParquetDataset typeX = catalog.dataset("theme_a_type_x");
            assertThat(typeX.schema().leafColumns()).contains(ColumnPath.of("theme"), ColumnPath.of("type"));
        }
    }

    @Test
    void partitionDepthMergesLevels(@TempDir Path dir) throws Exception {
        Path release = writeThreePartitions(dir);
        FileSource source = FileSource.directory(release, "**/*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.of(1))) {
            assertThat(catalog.datasets()).containsExactly("theme_a", "theme_b");
            ParquetDataset themeA = catalog.dataset("theme_a");
            assertThat(countAll(themeA)).isEqualTo(7);
            assertThat(themeA.count(Pred.col("type").eq("x"), ReadOptions.DEFAULTS))
                    .isEqualTo(4);
        }
    }

    @Test
    void partitionDepthZero(@TempDir Path dir) throws Exception {
        Path release = writeThreePartitions(dir);
        FileSource source = FileSource.directory(release, "**/*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.of(0))) {
            assertThat(catalog.datasets()).containsExactly("release");
            assertThat(countAll(catalog.dataset("release"))).isEqualTo(9);
        }
    }

    @Test
    void plainFilesArePerFile(@TempDir Path dir) throws Exception {
        Path release = Files.createDirectory(dir.resolve("release"));
        writeNoYearFile(release.resolve("a.parquet"), 1);
        writeYearFile(release.resolve("b.parquet"), 2023, 1);
        FileSource source = FileSource.directory(release, "**/*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.empty())) {
            assertThat(catalog.datasets()).containsExactly("a", "b");
        }
    }

    @Test
    void partitionOpenReadsNoFile(@TempDir Path dir) throws Exception {
        writeNoYearFile(partitionFile(dir, "theme=a/1.parquet"), 1);
        writeNoYearFile(partitionFile(dir, "theme=b/1.parquet"), 1);
        CountingFileSource source = new CountingFileSource(dir, List.of("theme=a/1.parquet", "theme=b/1.parquet"));

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.empty())) {
            assertThat(catalog.datasets()).containsExactly("theme_a", "theme_b");
            assertThat(source.totalOpens()).isZero();

            catalog.dataset("theme_a");
            assertThat(source.openCount("theme=a/1.parquet")).isEqualTo(1);
            assertThat(source.totalOpens()).isEqualTo(1);
        }
    }

    @Test
    void equalPartitionNamesFail() {
        ClosingSpyFileSource source = new ClosingSpyFileSource(
                List.of(stubEntry("v1/year=2023/x.parquet"), stubEntry("v2/year=2023/y.parquet")));
        OptionalInt allLevels = OptionalInt.empty();

        assertThatThrownBy(() -> FilesetCatalog.openPerPartition(source, allLevels))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("v1/year=2023/x.parquet")
                .hasMessageContaining("v2/year=2023/y.parquet");
        assertThat(source.closed).isTrue();
    }

    // The listing of the source fails: a depth checked after the listing reports that failure instead.
    @Test
    void negativePartitionDepthFails() {
        ClosingSpyFileSource source = new ClosingSpyFileSource(new IllegalStateException("listed"));
        OptionalInt negative = OptionalInt.of(-1);

        assertThatThrownBy(() -> FilesetCatalog.openPerPartition(source, negative))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("partition depth is negative: -1");
        assertThat(source.closed).isTrue();
    }

    @Test
    void emptyPartitionSourceRejected() {
        ClosingSpyFileSource emptySource = new ClosingSpyFileSource();
        OptionalInt allLevels = OptionalInt.empty();

        assertThatThrownBy(() -> FilesetCatalog.openPerPartition(emptySource, allLevels))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no files found");
        assertThat(emptySource.closed).isTrue();
    }

    @Test
    void singleFileKeysAboveRoot(@TempDir Path dir) throws Exception {
        Path file = partitionFile(dir.resolve("release"), "year=2023/a.parquet");
        writeNoYearFile(file, 4);

        try (FilesetCatalog catalog = FilesetCatalog.open(FileSource.file(file), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset("a");
            assertThat(ds.schema().leafColumns()).contains(ColumnPath.of("year"));
            assertThat(ds.count(Pred.col("year").eq(2023L), ReadOptions.DEFAULTS))
                    .isEqualTo(countAll(ds));
        }
    }

    @Test
    void perFileKeysAboveRoot(@TempDir Path dir) throws Exception {
        Path file = partitionFile(dir.resolve("release"), "year=2023/a.parquet");
        writeNoYearFile(file, 4);
        FileSource source = FileSource.directory(file.getParent(), "*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerFile(source)) {
            assertThat(catalog.datasets()).containsExactly("a");
            assertThat(catalog.dataset("a").schema().leafColumns()).contains(ColumnPath.of("year"));
        }
    }

    @Test
    void keysAboveRootBecomeColumns(@TempDir Path dir) throws Exception {
        Path root = Files.createDirectories(dir.resolve("release").resolve("year=2023"));
        writeNoYearFile(root.resolve("a.parquet"), 4);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(root, "*.parquet"), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            assertThat(ds.schema().leafColumns()).contains(ColumnPath.of("year"));
            assertThat(ds.count(Pred.col("year").eq(2023L), ReadOptions.DEFAULTS))
                    .isEqualTo(4);
            assertThat(ds.count(Pred.col("year").eq(2024L), ReadOptions.DEFAULTS))
                    .isZero();
        }
    }

    @Test
    void hiveKeyWithNestedColumns(@TempDir Path root) throws Exception {
        List<Map<String, Object>> expected = writeNestedTree(root);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(root, "**.parquet"), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, Projection.ALL)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(batchRows(ds, Projection.ALL)).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    @Test
    void projectsNestedByGroupName(@TempDir Path root) throws Exception {
        List<Map<String, Object>> expected = writeNestedTree(root);
        expected.forEach(row -> row.remove("id"));
        Projection groupsAndYear = Projection.ofPhysical(List.of(
                ColumnPath.of("brand"),
                ColumnPath.of("tags"),
                ColumnPath.of("addresses"),
                ColumnPath.of("attributes"),
                ColumnPath.of("year")));

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(root, "**.parquet"), CatalogOptions.defaults())) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, groupsAndYear)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(batchRows(ds, groupsAndYear)).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    @Test
    void nullPartitionReadsAsNull(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "dt=2024-01-15/a.parquet"), 2);
        writeNoYearFile(partitionFile(root, "dt=__HIVE_DEFAULT_PARTITION__/b.parquet"), 3);
        Predicate onTheDay = Pred.col("dt").eq(LocalDate.of(2024, 1, 15));

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            SchemaNode.Primitive dt =
                    (SchemaNode.Primitive) ds.schema().find(ColumnPath.of("dt")).orElseThrow();
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);
            Map<String, FileExplain> files = explainedFiles(ds.explain(onTheDay, Projection.ALL, ReadOptions.DEFAULTS));

            assertThat(dt.logicalType()).contains(new LogicalType.DateType());
            assertThat(rows).hasSize(5).allSatisfy(row -> assertThat(row).containsKey("dt"));
            assertThat(rows).filteredOn(row -> row.get("dt") == null).hasSize(3);
            assertThat(ds.count(Pred.col("dt").isNull(), ReadOptions.DEFAULTS)).isEqualTo(3);
            assertThat(files.get("dt=__HIVE_DEFAULT_PARTITION__/b.parquet").outcome())
                    .isEqualTo(Outcome.SKIP);
            assertThat(ds.count(onTheDay, ReadOptions.DEFAULTS)).isEqualTo(2);
            // A null key matches neither the comparison nor its negation.
            assertThat(ds.count(Pred.not(onTheDay), ReadOptions.DEFAULTS)).isZero();
        }
    }

    @Test
    void unevenDepthReadsNull(@TempDir Path dir) throws Exception {
        writeNoYearFile(partitionFile(dir, "a=1/x.parquet"), 2);
        writeNoYearFile(partitionFile(dir, "a=1/b=2/y.parquet"), 3);
        FileSource source = FileSource.directory(dir, "**/*.parquet");

        try (FilesetCatalog catalog = FilesetCatalog.openPerPartition(source, OptionalInt.of(1))) {
            assertThat(catalog.datasets()).containsExactly("a_1");
            List<Map<String, Object>> rows = rows(catalog.dataset("a_1"), Projection.ALL);

            assertThat(rows).hasSize(5).allSatisfy(row -> assertThat(row).containsKey("b"));
            assertThat(rows).extracting(row -> row.get("b")).containsExactlyInAnyOrder(null, null, 2L, 2L, 2L);
        }
    }

    @Test
    void keyColumnInSomeFiles(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "year=2023/a.parquet"), 4);
        writeYearFile(partitionFile(root, "year=2024/b.parquet"), 2024, 3);
        Predicate year2023 = Pred.col("year").eq(2023);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            SchemaNode year = ds.schema().find(ColumnPath.of("year")).orElseThrow();
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);
            Map<String, FileExplain> files = explainedFiles(ds.explain(year2023, Projection.ALL, ReadOptions.DEFAULTS));

            assertThat(((SchemaNode.Primitive) year).kind()).isEqualTo(PrimitiveKind.INT32);
            assertThat(rows).extracting(row -> row.get("year")).containsOnly(2023, 2024);
            assertThat(rows).filteredOn(row -> row.get("year").equals(2023)).hasSize(4);
            assertThat(batchRows(ds, Projection.ALL)).containsExactlyInAnyOrderElementsOf(rows);
            assertThat(files.get("year=2024/b.parquet").outcome()).isEqualTo(Outcome.SKIP);
            assertThat(ds.count(year2023, ReadOptions.DEFAULTS)).isEqualTo(4);
        }
    }

    // Each file presents the key: from its column, or from its path.
    @Test
    void keyInEachPathIsNotNull(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "year=2023/a.parquet"), 4);
        writeYearFile(partitionFile(root, "year=2024/b.parquet"), 2024, 3);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(ds.columnsNullInSomeFiles()).isEmpty();
        }
    }

    @Test
    void keyMissingFromAPathIsNull(@TempDir Path root) throws Exception {
        writeNoYearFile(root.resolve("a.parquet"), 2);
        writeNoYearFile(partitionFile(root, "region=x/b.parquet"), 3);
        writeNoYearFile(partitionFile(root, "region=__HIVE_DEFAULT_PARTITION__/c.parquet"), 1);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(ds.columnsNullInSomeFiles()).containsExactly(entry(ColumnPath.of("region"), "a.parquet"));
        }
    }

    @Test
    void leadingZeroKeyTakesFileType(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "month=01/a.parquet"), 2);
        writeIntKeyFile(partitionFile(root, "month=12/b.parquet"), "month", 12, 3);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, Projection.ALL))
                    .extracting(row -> row.get("month"))
                    .containsExactlyInAnyOrder(1, 1, 12, 12, 12);
        }
    }

    @Test
    void unparsableKeyNamesTheFile(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "year=abc/a.parquet"), 1);
        writeYearFile(partitionFile(root, "year=2024/b.parquet"), 2024, 1);

        try (FilesetCatalog catalog = openTree(root)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("year=abc/a.parquet")
                    .hasMessageContaining("'year'")
                    .hasMessageContaining("'abc'")
                    .hasMessageContaining("INT32");
        }
    }

    // A DATE column stores the days of INT32. A read of this path value would fail.
    @Test
    void farPathDateNamesTheFile(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "dt=+6000000-01-01/a.parquet"), 1);
        writeKeyColumnFile(partitionFile(root, "dt=2024-01-01/b.parquet"), "required int32 dt (DATE);", 19_723);

        try (FilesetCatalog catalog = openTree(root)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("dt=+6000000-01-01/a.parquet")
                    .hasMessageContaining("'dt'")
                    .hasMessageContaining("'+6000000-01-01'")
                    .hasMessageContaining("INT32 (DATE)");
        }
    }

    @ParameterizedTest
    @MethodSource("keyColumnsOfOtherTypes")
    void keyColumnOfOtherTypeFails(String column, String type, @TempDir Path root) throws Exception {
        String key = column.substring(column.lastIndexOf(' ') + 1);
        writeNoYearFile(partitionFile(root, key + "=12/a.parquet"), 1);
        writeKeyColumnFile(partitionFile(root, key + "=13/b.parquet"), column + " (" + type + ");", 13);

        try (FilesetCatalog catalog = openTree(root)) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("'" + key + "'")
                    .hasMessageContaining(type.startsWith("DECIMAL") ? "INT32 (DECIMAL(4,2))" : "INT64 (TIMESTAMP(")
                    .hasMessageContaining(key + "=12/a.parquet");
        }
    }

    static Stream<Arguments> keyColumnsOfOtherTypes() {
        return Stream.of(
                Arguments.of("required int32 price", "DECIMAL(4,2)"),
                Arguments.of("required int64 ts", "TIMESTAMP(MICROS,true)"));
    }

    // The path value 12 does not stand for the decimal 12.00 or for a timestamp: the statistics of the footer apply.
    @ParameterizedTest
    @MethodSource("keyColumnsHeldByTheFile")
    void heldKeyKeepsFooterStats(String key, String column, long stored, Predicate matching, @TempDir Path root)
            throws Exception {
        writeKeyColumnFile(partitionFile(root, key + "=12/a.parquet"), column, stored);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, matching, Projection.ALL)).hasSize(1);
            assertThat(ds.count(matching, ReadOptions.DEFAULTS)).isEqualTo(1);
        }
    }

    static Stream<Arguments> keyColumnsHeldByTheFile() {
        long micros = 1_700_000_000_000_000L;
        Value.DecimalVal twelve = new Value.DecimalVal(new BigDecimal("12.00"));
        return Stream.of(
                Arguments.of(
                        "price",
                        "required int32 price (DECIMAL(9,2));",
                        1200L,
                        new Predicate.Eq(ColumnPath.of("price"), twelve)),
                Arguments.of(
                        "ts",
                        "required int64 ts (TIMESTAMP(MICROS,true));",
                        micros,
                        Pred.col("ts").eq(micros)));
    }

    // The file stores a null year below the folder year=2024.
    @Test
    void heldKeyNullRowIsFound(@TempDir Path root) throws Exception {
        writeNullableYearFile(partitionFile(root, "year=2024/a.parquet"));
        Predicate yearIsNull = Pred.col("year").isNull();

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, yearIsNull, Projection.ALL)).hasSize(1);
            assertThat(ds.count(yearIsNull, ReadOptions.DEFAULTS)).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {8, 16, 32})
    void signedIntKeyColumnIsAccepted(int bitWidth, @TempDir Path root) throws Exception {
        String column = "required int32 n (INTEGER(%d,true));".formatted(bitWidth);
        writeNoYearFile(partitionFile(root, "n=7/a.parquet"), 2);
        writeKeyColumnFile(partitionFile(root, "n=8/b.parquet"), column, 8);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));

            assertThat(rows(ds, Projection.ALL)).extracting(row -> row.get("n")).containsExactlyInAnyOrder(7, 7, 8);
        }
    }

    @Test
    void allNullKeyIsString(@TempDir Path root) throws Exception {
        writeNoYearFile(partitionFile(root, "dt=__HIVE_DEFAULT_PARTITION__/a.parquet"), 2);
        writeNoYearFile(partitionFile(root, "dt=__HIVE_DEFAULT_PARTITION__/b.parquet"), 3);

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            SchemaNode.Primitive dt =
                    (SchemaNode.Primitive) ds.schema().find(ColumnPath.of("dt")).orElseThrow();

            assertThat(dt.kind()).isEqualTo(PrimitiveKind.BYTE_ARRAY);
            assertThat(dt.logicalType()).contains(new LogicalType.StringType());
            assertThat(rows(ds, Projection.ALL))
                    .hasSize(5)
                    .allSatisfy(row -> assertThat(row).containsEntry("dt", null));
        }
    }

    // A file out of union order and without the key presents the key as null, in union order.
    @Test
    void keyMissingFromReorderedFile(@TempDir Path dir) throws Exception {
        writeOrderedFile(partitionFile(dir, "k=1/a.parquet"), 2);
        writeSwappedFile(dir.resolve("z.parquet"), 3);

        try (FilesetCatalog catalog = openTree(dir)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            List<String> expected = List.of("id", "props", "name", "k");
            List<Map<String, Object>> rows = rows(ds, Projection.ALL);

            assertThat(rows)
                    .hasSize(5)
                    .allSatisfy(row -> assertThat(List.copyOf(row.keySet())).isEqualTo(expected));
            assertThat(rowNamed(rows, "s1")).containsEntry("k", null);
            assertThat(rowNamed(rows, "o1")).containsEntry("k", 1L);
            assertThat(batchSchemasByFirstName(ds, Projection.ALL).values())
                    .hasSize(2)
                    .allSatisfy(schema -> assertThat(topLevelNames(schema)).isEqualTo(expected));
        }
    }

    // Statistics cannot drop a file for v != 1.5, as a double may be NaN; the partition value of the file drops it.
    @Test
    void explainNamesTheRealCause(@TempDir Path root) throws Exception {
        writeFileA(partitionFile(root, "v=1.5/a.parquet"), 2);
        writeFileB(partitionFile(root, "v=2.5/b.parquet"), 3);
        Predicate predicate =
                Pred.and(Pred.col("v").notEq(1.5), Pred.col("score").isNull());

        try (FilesetCatalog catalog = openTree(root)) {
            ParquetDataset ds = catalog.dataset(catalog.datasets().get(0));
            FileExplain fileA = explainedFiles(ds.explain(predicate, Projection.ALL, ReadOptions.DEFAULTS))
                    .get("v=1.5/a.parquet");

            assertThat(fileA.outcome()).isEqualTo(Outcome.SKIP);
            assertThat(fileA.reason()).isEqualTo("partition value excluded");
        }
    }

    /**
     * Writes nested files under {@code year=2023} and {@code year=2024} and returns their rows read one file at a time,
     * each with its {@code year} key added.
     */
    private static List<Map<String, Object>> writeNestedTree(Path root) throws IOException {
        Path a = partitionFile(root, "year=2023/a.parquet");
        Path b = partitionFile(root, "year=2024/b.parquet");
        writeNestedFile(a, 1, 2);
        writeNestedFile(b, 3, 2);
        List<Map<String, Object>> rows = new ArrayList<>(withYear(singleFileRows(a), 2023L));
        rows.addAll(withYear(singleFileRows(b), 2024L));
        return rows;
    }

    private static List<Map<String, Object>> singleFileRows(Path file) {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file);
                Stream<ParquetRecord> rows = ParquetFileReader.open(source)
                        .read(Predicate.ALWAYS_TRUE, Projection.ALL, ReadOptions.DEFAULTS)) {
            return rows.map(PlainRecords::of).toList();
        }
    }

    private static List<Map<String, Object>> withYear(List<Map<String, Object>> rows, long year) {
        rows.forEach(row -> row.put("year", year));
        return rows;
    }

    private static List<Map<String, Object>> rows(ParquetDataset dataset, Projection projection) {
        return rows(dataset, Predicate.ALWAYS_TRUE, projection);
    }

    private static List<Map<String, Object>> rows(ParquetDataset dataset, Predicate predicate, Projection projection) {
        try (Stream<ParquetRecord> rows = dataset.read(predicate, projection, ReadOptions.DEFAULTS)) {
            return rows.map(PlainRecords::of).toList();
        }
    }

    /** The files of an explain plan by location. */
    private static Map<String, FileExplain> explainedFiles(DatasetExplainPlan plan) {
        Map<String, FileExplain> files = new HashMap<>();
        for (FileExplain file : plan.files()) {
            files.put(file.location(), file);
        }
        return files;
    }

    private static List<Map<String, Object>> batchRows(ParquetDataset dataset, Projection projection) {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (Stream<ParquetRecordBatch> batches =
                dataset.readBatches(Predicate.ALWAYS_TRUE, projection, ReadOptions.DEFAULTS)) {
            batches.forEach(batch -> {
                try (ParquetRecordBatch owned = batch) {
                    for (int row = 0; row < owned.rowCount(); row++) {
                        rows.add(PlainRecords.of(owned.materialize(row)));
                    }
                }
            });
        }
        return rows;
    }

    /** Writes VALUE files under {@code release}: 4 rows in theme a type x, 3 in theme a type y, 2 in theme b. */
    private static Path writeThreePartitions(Path dir) throws IOException {
        Path release = Files.createDirectory(dir.resolve("release"));
        writeNoYearFile(partitionFile(release, "theme=a/type=x/1.parquet"), 4);
        writeNoYearFile(partitionFile(release, "theme=a/type=y/1.parquet"), 3);
        writeNoYearFile(partitionFile(release, "theme=b/type=z/1.parquet"), 2);
        return release;
    }

    private static FilesetCatalog openMerged(Path dir) {
        return FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults());
    }

    /** A catalog merging the files of {@code root} and of its folders, at any depth. */
    private static FilesetCatalog openTree(Path root) {
        return FilesetCatalog.open(FileSource.directory(root, "**.parquet"), CatalogOptions.defaults());
    }

    private static List<String> topLevelNames(ParquetSchema schema) {
        return schema.root().children().stream().map(SchemaNode::name).toList();
    }

    private static Map<String, Object> rowNamed(List<Map<String, Object>> rows, String name) {
        String plainName = utf8Hex(name);
        return rows.stream()
                .filter(row -> plainName.equals(row.get("name")))
                .findFirst()
                .orElseThrow();
    }

    /** A text value as {@link PlainRecords} presents it. */
    private static String utf8Hex(String text) {
        return HexFormat.of().formatHex(text.getBytes(StandardCharsets.UTF_8));
    }

    private static List<ParquetSchema> batchSchemas(ParquetDataset dataset) {
        List<ParquetSchema> schemas = new ArrayList<>();
        try (Stream<ParquetRecordBatch> batches =
                dataset.readBatches(Predicate.ALWAYS_TRUE, Projection.ALL, ReadOptions.DEFAULTS)) {
            batches.forEach(batch -> {
                try (ParquetRecordBatch owned = batch) {
                    schemas.add(owned.projectedSchema());
                }
            });
        }
        return schemas;
    }

    /** The schema of each batch, keyed by the plain value of the {@code name} column in its first row. */
    private static Map<String, ParquetSchema> batchSchemasByFirstName(ParquetDataset dataset, Projection projection) {
        Map<String, ParquetSchema> schemas = new HashMap<>();
        try (Stream<ParquetRecordBatch> batches =
                dataset.readBatches(Predicate.ALWAYS_TRUE, projection, ReadOptions.DEFAULTS)) {
            batches.forEach(batch -> {
                try (ParquetRecordBatch owned = batch) {
                    Map<String, Object> firstRow = PlainRecords.of(owned.materialize(0));
                    schemas.put(String.valueOf(firstRow.get("name")), owned.projectedSchema());
                }
            });
        }
        return schemas;
    }

    private static SchemaNode withoutFieldId(SchemaNode node) {
        return switch (node) {
            case SchemaNode.Primitive p ->
                new SchemaNode.Primitive(p.name(), p.repetition(), p.kind(), p.typeLength(), p.logicalType(), -1);
            case SchemaNode.Group g ->
                new SchemaNode.Group(g.name(), g.repetition(), g.children(), g.logicalType(), -1);
        };
    }

    private static Path partitionFile(Path root, String relativePath) throws IOException {
        Path file = root.resolve(relativePath);
        Files.createDirectories(file.getParent());
        return file;
    }

    private static long countAll(ParquetDataset dataset) {
        return dataset.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS);
    }

    /** A listed file that is never read: opening it fails. */
    private static FileEntry stubEntry(String relativePath) {
        return new FileEntry() {
            @Override
            public String relativePath() {
                return relativePath;
            }

            @Override
            public long sizeBytes() {
                return -1;
            }

            @Override
            public ByteRangeSource open() {
                throw new UnsupportedOperationException("stub entry " + relativePath);
            }
        };
    }

    @Test
    void invalidGeoMetadataDegradesToGeometrylessType(@TempDir Path dir) throws Exception {
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"value","type":"double"}
                        ]}""");
        writeRows(dir.resolve("good.parquet"), schema, Map.of(), 2);
        writeRows(dir.resolve("bad.parquet"), schema, Map.of("geo", "{ this is not valid json"), 2);

        try (FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.directory(dir, "*.parquet"),
                CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");
            assertThat(ds).isInstanceOf(GeoParquetDataset.class);
            assertThat(((GeoParquetDataset) ds).geoMetadata()).isEmpty();
        }
    }

    // A NaN bbox in the geo metadata of a file does not set its schema apart from the other files.
    @Test
    void fileWithNaNBboxJoinsDataset(@TempDir Path dir) throws Exception {
        writePoints(dir.resolve("bounded.parquet"), geoMetadata("[0.0, 0.0, 1.0, 1.0]"), 2);
        // The JSON encoder of Python writes NaN without quotes for the bbox of a column without coordinates.
        writePoints(dir.resolve("unbounded.parquet"), geoMetadata("[NaN, NaN, NaN, NaN]"), 2);

        try (FilesetCatalog catalog = FilesetCatalog.open(
                FileSource.directory(dir, "*.parquet"),
                CatalogOptions.builder().datasetName("places").build())) {
            ParquetDataset ds = catalog.dataset("places");

            assertThat(((GeoParquetDataset) ds).geoMetadata()).isPresent();
            assertThat(ds.count(Predicate.ALWAYS_TRUE, ReadOptions.DEFAULTS)).isEqualTo(4);
            Predicate aroundThePoints = Pred.col("geometry").bboxIntersects(Bbox.of2d(0.0, 0.0, 1.0, 1.0));
            assertThat(ds.count(aroundThePoints, ReadOptions.DEFAULTS)).isEqualTo(4);
        }
    }

    private static Map<String, String> geoMetadata(String bbox) {
        String geo = """
                {"version": "1.0.0", "primary_column": "geometry",
                 "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"], "bbox": %s}}}
                """.formatted(bbox);
        return Map.of("geo", geo);
    }

    private static Map<String, String> geoMetadataWithEdges(String edges) {
        String geo = """
                {"version": "1.1.0", "primary_column": "geometry",
                 "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"], "edges": "%s"}}}
                """.formatted(edges);
        return Map.of("geo", geo);
    }

    /** Writes {@code rowCount} rows holding the point (0.5, 0.5) in a WKB {@code geometry} column. */
    private static void writePoints(Path out, Map<String, String> metadata, int rowCount) throws IOException {
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"geometry","type":"bytes"}
                        ]}""");
        try (ParquetWriter<GenericData.Record> writer = parquetWriter(out, schema, metadata)) {
            for (int i = 0; i < rowCount; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("geometry", wkbPoint(0.5, 0.5));
                writer.write(row);
            }
        }
    }

    private static ByteBuffer wkbPoint(double x, double y) {
        ByteBuffer wkb = ByteBuffer.allocate(21).order(ByteOrder.LITTLE_ENDIAN);
        wkb.put((byte) 1).putInt(1).putDouble(x).putDouble(y);
        return wkb.flip();
    }

    private static void writeRows(Path out, Schema schema, Map<String, String> extraMetadata, int rowCount)
            throws IOException {
        try (ParquetWriter<GenericData.Record> writer = parquetWriter(out, schema, extraMetadata)) {
            for (int i = 0; i < rowCount; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("value", i * 1.5);
                writer.write(row);
            }
        }
    }

    private static void writeYearFile(Path out, int year, int rowCount) throws IOException {
        writeIntKeyFile(out, "year", year, rowCount);
    }

    /** Writes {@code rowCount} rows with an INT32 column {@code key} holding {@code value}, and a double. */
    private static void writeIntKeyFile(Path out, String key, int value, int rowCount) throws IOException {
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"%s","type":"int"},
                          {"name":"value","type":"double"}
                        ]}""".formatted(key));
        try (ParquetWriter<GenericData.Record> writer = parquetWriter(out, schema)) {
            for (int i = 0; i < rowCount; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put(key, value);
                row.put("value", i * 1.5);
                writer.write(row);
            }
        }
    }

    /** Writes a row with the year 2024 and a row with a null year. */
    private static void writeNullableYearFile(Path out) throws IOException {
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"year","type":["null","int"],"default":null},
                          {"name":"value","type":"double"}
                        ]}""");
        writeRecords(out, schema, 2, index -> {
            GenericData.Record row = new GenericData.Record(schema);
            row.put("year", index == 0 ? 2024 : null);
            row.put("value", index * 1.5);
            return row;
        });
    }

    private static void writeNoYearFile(Path out, int rowCount) throws IOException {
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"value","type":"double"}
                        ]}""");
        try (ParquetWriter<GenericData.Record> writer = parquetWriter(out, schema)) {
            for (int i = 0; i < rowCount; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("value", i * 1.5);
                writer.write(row);
            }
        }
    }

    /**
     * Writes {@code rowCount} rows with a struct, a list of strings, a list of structs and a map, numbered from
     * {@code firstId}.
     */
    private static void writeNestedFile(Path out, int firstId, int rowCount) throws IOException {
        try (ParquetWriter<GenericData.Record> writer = AvroParquetWriter.<GenericData.Record>builder(
                        new LocalOutputFile(out))
                .withSchema(NESTED_SCHEMA)
                .withConf(new PlainParquetConfiguration(Map.of("parquet.avro.write-old-list-structure", "false")))
                .build()) {
            for (int id = firstId; id < firstId + rowCount; id++) {
                writer.write(nestedRow(id));
            }
        }
    }

    private static GenericData.Record nestedRow(int id) {
        Schema brandSchema = NESTED_SCHEMA.getField("brand").schema();
        Schema addressSchema = NESTED_SCHEMA.getField("addresses").schema().getElementType();
        GenericData.Record brand = new GenericData.Record(brandSchema);
        brand.put("name", "brand-" + id);
        brand.put("rank", id * 10);
        GenericData.Record address = new GenericData.Record(addressSchema);
        address.put("locality", "town-" + id);
        address.put("postcode", "0000" + id);
        GenericData.Record row = new GenericData.Record(NESTED_SCHEMA);
        row.put("id", id);
        row.put("brand", brand);
        row.put("tags", List.of("tag-" + id, "extra"));
        row.put("addresses", List.of(address));
        row.put("attributes", Map.of("key-" + id, "value-" + id));
        return row;
    }

    /**
     * Writes {@code a.parquet} with 2 rows of file A, {@code b.parquet} with 3 of B and {@code c.parquet} with 4 of C.
     */
    private static void writeUnionFiles(Path dir) throws IOException {
        writeFileA(dir.resolve("a.parquet"), 2);
        writeFileB(dir.resolve("b.parquet"), 3);
        writeFileC(dir.resolve("c.parquet"), 4);
    }

    private static void writeFileA(Path out, int rowCount) throws IOException {
        writeRecords(out, FILE_A, rowCount, i -> {
            GenericData.Record row = new GenericData.Record(FILE_A);
            row.put("id", i);
            row.put("name", "a" + i);
            return row;
        });
    }

    private static void writeFileB(Path out, int rowCount) throws IOException {
        Schema propsSchema = FILE_B.getField("props").schema();
        writeRecords(out, FILE_B, rowCount, i -> {
            GenericData.Record props = new GenericData.Record(propsSchema);
            props.put("a", i);
            props.put("b", "p" + i);
            GenericData.Record row = new GenericData.Record(FILE_B);
            row.put("id", 100L + i);
            row.put("name", "b" + i);
            row.put("score", i * 1.5);
            row.put("tags", List.of("t" + i));
            row.put("props", props);
            row.put("attrs", Map.of("k", "v" + i));
            return row;
        });
    }

    private static void writeFileC(Path out, int rowCount) throws IOException {
        writeRecords(out, FILE_C, rowCount, i -> {
            GenericData.Record row = new GenericData.Record(FILE_C);
            row.put("name", "c" + i);
            row.put("flag", i % 2 == 0);
            return row;
        });
    }

    private static void writeOrderedFile(Path out, int rowCount) throws IOException {
        writeRecords(out, ORDERED, rowCount, i -> {
            GenericData.Record row = new GenericData.Record(ORDERED);
            row.put("id", i);
            row.put("props", props(ORDERED, i));
            row.put("name", "o" + i);
            return row;
        });
    }

    private static void writeSwappedFile(Path out, int rowCount) throws IOException {
        writeRecords(out, SWAPPED, rowCount, i -> {
            GenericData.Record row = new GenericData.Record(SWAPPED);
            row.put("name", "s" + i);
            row.put("props", props(SWAPPED, i));
            row.put("id", 10 + i);
            return row;
        });
    }

    private static GenericData.Record props(Schema rowSchema, int i) {
        GenericData.Record props =
                new GenericData.Record(rowSchema.getField("props").schema());
        props.put("a", i);
        props.put("b", "p" + i);
        return props;
    }

    private static void writeTextIdFile(Path out, int rowCount) throws IOException {
        writeRecords(out, TEXT_ID, rowCount, i -> {
            GenericData.Record row = new GenericData.Record(TEXT_ID);
            row.put("id", "id-" + i);
            return row;
        });
    }

    private static void writeRecords(Path out, Schema schema, int rowCount, IntFunction<GenericData.Record> rowAt)
            throws IOException {
        try (ParquetWriter<GenericData.Record> writer = AvroParquetWriter.<GenericData.Record>builder(
                        new LocalOutputFile(out))
                .withSchema(schema)
                .withConf(new PlainParquetConfiguration(Map.of("parquet.avro.write-old-list-structure", "false")))
                .build()) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowAt.apply(i));
            }
        }
    }

    /** Writes one row with the key column declared by {@code keyColumn} holding {@code value}, and a double. */
    private static void writeKeyColumnFile(Path out, String keyColumn, long value) throws IOException {
        MessageType schema =
                MessageTypeParser.parseMessageType("message row { " + keyColumn + " required double value; }");
        String key = schema.getFieldName(0);
        Group row = new SimpleGroupFactory(schema).newGroup();
        if (schema.getType(0).asPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.INT32) {
            row.add(key, (int) value);
        } else {
            row.add(key, value);
        }
        row.add("value", 1.5);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(out))
                .withType(schema)
                .withConf(new PlainParquetConfiguration())
                .build()) {
            writer.write(row);
        }
    }

    /** Writes one row with a repeated {@code values} column without a list annotation. */
    private static void writeRepeatedValuesFile(Path out) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
                "message row { required int32 id; required binary name (STRING); repeated int32 values; }");
        Group row = new SimpleGroupFactory(schema).newGroup();
        row.add("id", 1);
        row.add("name", "r1");
        row.add("values", 1);
        row.add("values", 2);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(out))
                .withType(schema)
                .withConf(new PlainParquetConfiguration())
                .build()) {
            writer.write(row);
        }
    }

    private static ParquetWriter<GenericData.Record> parquetWriter(Path out, Schema schema) throws IOException {
        return parquetWriter(out, schema, Map.of());
    }

    private static ParquetWriter<GenericData.Record> parquetWriter(
            Path out, Schema schema, Map<String, String> extraMetadata) throws IOException {
        return AvroParquetWriter.<GenericData.Record>builder(new LocalOutputFile(out))
                .withSchema(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withWriterVersion(WriterVersion.PARQUET_2_0)
                .withExtraMetaData(extraMetadata)
                .build();
    }
}
