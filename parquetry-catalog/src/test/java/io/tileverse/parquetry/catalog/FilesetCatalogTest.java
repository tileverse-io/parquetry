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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Stream;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.tileverse.parquetry.columnar.ParquetRecordBatch;
import io.tileverse.parquetry.data.ParquetFileReader;
import io.tileverse.parquetry.data.ReadOptions;
import io.tileverse.parquetry.dataset.DatasetCapabilities;
import io.tileverse.parquetry.dataset.GeoParquetDataset;
import io.tileverse.parquetry.dataset.ParquetDataset;
import io.tileverse.parquetry.dataset.ParquetSource;
import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.format.ParquetFormatException;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.io.FileEntry;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.testsupport.CorpusFixtures;
import io.tileverse.parquetry.testsupport.PlainRecords;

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
        writeNoYearFile(dir.resolve("b.parquet"), 2);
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
    void schemaMismatchFailsAtFirstDatasetAccessNamingBothFiles(@TempDir Path dir) throws Exception {
        Files.copy(FILE, dir.resolve("a.parquet"));
        writeNoYearFile(dir.resolve("b.parquet"), 1);

        try (FilesetCatalog catalog =
                FilesetCatalog.open(FileSource.directory(dir, "*.parquet"), CatalogOptions.defaults())) {
            String name = catalog.datasets().get(0);
            assertThatThrownBy(() -> catalog.dataset(name))
                    .isInstanceOf(ParquetSchemaException.class)
                    .hasMessageContaining("do not share a schema")
                    .hasMessageContaining("a.parquet")
                    .hasMessageContaining("b.parquet");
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
        try (Stream<ParquetRecord> rows = dataset.read(Predicate.ALWAYS_TRUE, projection, ReadOptions.DEFAULTS)) {
            return rows.map(PlainRecords::of).toList();
        }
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
        Schema schema = new Schema.Parser().parse("""
                        {"type":"record","name":"Row","fields":[
                          {"name":"year","type":"int"},
                          {"name":"value","type":"double"}
                        ]}""");
        try (ParquetWriter<GenericData.Record> writer = parquetWriter(out, schema)) {
            for (int i = 0; i < rowCount; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("year", year);
                row.put("value", i * 1.5);
                writer.write(row);
            }
        }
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
