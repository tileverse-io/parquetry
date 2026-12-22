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
package io.tileverse.parquetry.data;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeRequest;

import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.SpatialReadProbe;
import io.tileverse.parquetry.format.ColumnMetaData;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.format.ParquetFormat;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.runtime.ParquetRuntime;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.geoparquet.BboxCovering;
import io.tileverse.parquetry.testsupport.RecordingByteRangeSource;
import io.tileverse.parquetry.testsupport.Wkb;

class StagedReadContractsTest {
    private static final ColumnPath GEOMETRY = ColumnPath.of("geometry");
    private static final ColumnPath ID = ColumnPath.of("id");
    private static final ColumnPath OSM_TYPE = ColumnPath.of("osm_type");
    private static final ColumnPath TAGS = ColumnPath.of("tags");
    private static final BboxCovering COVERING = BboxCovering.conventional();
    private static final Bbox QUERY = Bbox.of2d(-1, -1, 2, 2);

    @TempDir
    Path tempDir;

    @Test
    void sharedPredicateAndOutputGeometryChunkIsFetchedOnce() throws Exception {
        Path file = write("reuse.parquet", false, List.of(row(1, Map.of("highway", "residential"), 0)));
        Span geometry = span(file, 0, GEOMETRY);
        try (RecordingByteRangeSource source = new RecordingByteRangeSource(ByteRangeSource.ofFile(file))) {
            ParquetFileReader reader = open(source);
            source.reset();
            try (Stream<ParquetRecord> rows =
                    reader.read(spatial(), Projection.ofPhysical(Set.of(ID, GEOMETRY)), recordOnly())) {
                assertThat(rows.map(row -> row.getInt(ID)).toList()).containsExactly(1);
            }
            assertThat(source.readCountIn(geometry.start(), geometry.end())).isEqualTo(1);
        }
    }

    @Test
    void aPartiallyFetchedGeometryChunkIsNotReusedAsACompleteChunk() throws Exception {
        Path file = write(
                "partial-retention.parquet",
                false,
                List.of(row(1, Map.of("highway", "a"), 0), row(2, Map.of("highway", "b"), 5)));
        Span geometry = span(file, 0, GEOMETRY);
        try (RecordingByteRangeSource source = new RecordingByteRangeSource(ByteRangeSource.ofFile(file))) {
            ParquetFileReader reader = open(source);
            source.reset();
            Predicate predicate = Pred.col(GEOMETRY).bboxIntersects(QUERY);
            try (Stream<ParquetRecord> rows = reader.read(
                    predicate,
                    Projection.ofPhysical(Set.of(ID, GEOMETRY)),
                    ReadOptions.builder().readStrategy(ReadStrategy.STAGED).build())) {
                assertThat(rows.map(row -> row.getInt(ID)).toList()).containsExactly(1);
            }
            assertThat(source.readCountIn(geometry.start(), geometry.end()))
                    .as("the partial predicate fetch is not published as a complete reusable chunk")
                    .isGreaterThan(1);
        }
    }

    @Test
    void lateMaterializationOffersAcceptedUnitsToTheSpatialProbe() throws Exception {
        Path file = write(
                "late-spatial-planning.parquet",
                false,
                List.of(row(1, Map.of("highway", "a"), 0), row(2, Map.of("highway", "b"), .2)));
        SubstitutingProbe probe = new SubstitutingProbe();
        ReadOptions options = ReadOptions.builder()
                .readStrategy(ReadStrategy.STAGED)
                .spatialReadProbe(probe)
                .build();
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader reader = open(source);
            try (Stream<ParquetRecord> rows = reader.read(
                    Pred.col(GEOMETRY).bboxIntersects(QUERY), Projection.ofPhysical(Set.of(ID, GEOMETRY)), options)) {
                assertThat(rows).isEmpty();
            }
        }
        assertThat(probe.substitutes()).isPositive();
    }

    @Test
    void independentRowGroupsOverlapAndResultsRemainOrdered() throws Exception {
        Path file = write(
                "concurrent.parquet",
                true,
                List.of(row(1, Map.of("highway", "a"), 0), row(2, Map.of("highway", "b"), .2)));
        List<Span> geometry = List.of(span(file, 0, GEOMETRY), span(file, 1, GEOMETRY));
        try (ConcurrentGeometrySource source = new ConcurrentGeometrySource(ByteRangeSource.ofFile(file), geometry)) {
            ParquetFileReader reader = open(source);
            try (Stream<ParquetRecord> rows = reader.read(spatial(), Projection.ofPhysical(Set.of(ID)), recordOnly())) {
                assertThat(rows.map(row -> row.getInt(ID)).toList()).containsExactly(1, 2);
            }
            assertThat(source.overlapObserved()).isTrue();
        }
    }

    @Test
    void concurrentPageLocationInitializationAcrossRowGroups() throws Exception {
        List<Map<ColumnPath, Object>> input = List.of(
                row(1, Map.of("highway", "a"), 0),
                row(2, Map.of("highway", "b"), .1),
                row(3, Map.of("highway", "c"), .2),
                row(4, Map.of("highway", "d"), .3),
                row(5, Map.of("highway", "e"), .4),
                row(6, Map.of("highway", "f"), .5),
                row(7, Map.of("highway", "g"), .6),
                row(8, Map.of("highway", "h"), .7));
        Path file = writeGrouped("concurrent-indexes.parquet", 4, input);
        List<Span> geometry = List.of(span(file, 0, GEOMETRY), span(file, 1, GEOMETRY));
        try (ConcurrentGeometrySource source = new ConcurrentGeometrySource(ByteRangeSource.ofFile(file), geometry)) {
            ParquetFileReader reader = open(source);
            try (Stream<ParquetRecord> rows = reader.read(
                    spatial(),
                    Projection.ofPhysical(Set.of(ID)),
                    ReadOptions.builder().readStrategy(ReadStrategy.STAGED).build())) {
                assertThat(rows.map(row -> row.getInt(ID)).toList()).containsExactly(1, 2, 3, 4, 5, 6, 7, 8);
            }
            assertThat(source.overlapObserved()).isTrue();
        }
    }

    @Test
    void statefulSpatialProbeRunsSequentiallyInPhysicalRowGroupOrder() throws Exception {
        Path file = write(
                "stateful-probe.parquet",
                true,
                List.of(row(1, Map.of("highway", "a"), 0), row(2, Map.of("highway", "b"), .2)));
        List<Span> geometry = List.of(span(file, 0, GEOMETRY), span(file, 1, GEOMETRY));
        StatefulProbe probe = new StatefulProbe();
        ReadOptions options = ReadOptions.builder()
                .readStrategy(ReadStrategy.STAGED)
                .useStatsFilter(false)
                .useColumnIndexFilter(false)
                .useBloomFilter(false)
                .spatialReadProbe(probe)
                .build();
        try (DelayedFirstGeometrySource source =
                new DelayedFirstGeometrySource(ByteRangeSource.ofFile(file), geometry.getFirst())) {
            ParquetFileReader reader = open(source);
            try (Stream<ParquetRecord> rows =
                    reader.read(spatial(), Projection.ofPhysical(Set.of(ID, GEOMETRY)), options)) {
                assertThat(rows.map(row -> row.getInt(ID)).toList()).containsExactly(1, 2);
            }
        }
        assertThat(probe.concurrentAccess()).isFalse();
        assertThat(probe.rowEnvelopes()).containsExactly(0d, .2d);
    }

    private ParquetFileReader open(ByteRangeSource source) {
        ParquetRuntime runtime = ParquetRuntime.builder()
                .maxConcurrentFetchesPerRead(2)
                .maxDecodeAhead(1)
                .build();
        return ParquetFileReader.open(source, runtime, Optional.empty());
    }

    private static Predicate spatial() {
        return Pred.col(GEOMETRY).bboxIntersects(QUERY).and(Pred.col(OSM_TYPE).eq("node"));
    }

    private static ReadOptions recordOnly() {
        return ReadOptions.builder()
                .readStrategy(ReadStrategy.STAGED)
                .useStatsFilter(false)
                .useColumnIndexFilter(false)
                .useBloomFilter(false)
                .build();
    }

    private Path write(String name, boolean oneRowGroups, List<Map<ColumnPath, Object>> rows) throws Exception {
        return writeGrouped(name, oneRowGroups ? 1 : Integer.MAX_VALUE, rows);
    }

    private Path writeGrouped(String name, int rowsPerGroup, List<Map<ColumnPath, Object>> rows) throws Exception {
        Path file = tempDir.resolve(name);
        WriteOptions.Builder options = WriteOptions.builder()
                .tempDir(tempDir)
                .pageValueLimit(1)
                .geoParquetMetadata(WriteOptions.GeoParquetMetadataMode.V1_1_ONLY)
                .bboxCovering(WriteOptions.CoveringMode.AUTO)
                .crsEpsg("geometry", 4326);
        if (rowsPerGroup != Integer.MAX_VALUE) options.rowGroupSize(WriteOptions.RowGroupSize.rows(rowsPerGroup));
        try (ParquetFileWriter writer =
                ParquetFileWriter.create(Files.newOutputStream(file), schema(), options.build())) {
            int rowNumber = 0;
            for (Map<ColumnPath, Object> row : rows) {
                ParquetRecordBatchBuilder batch = ParquetRecordBatchBuilder.forSchema(schema());
                batch.setInt(ID, (Integer) row.get(ID)).setString(OSM_TYPE, (String) row.get(OSM_TYPE));
                @SuppressWarnings("unchecked")
                Map<String, String> tags = (Map<String, String>) row.get(TAGS);
                batch.beginMap("tags");
                for (Map.Entry<String, String> entry : tags.entrySet()) {
                    batch.putEntry()
                            .setString(ColumnPath.of("key_value", "key"), entry.getKey())
                            .setString(ColumnPath.of("key_value", "value"), entry.getValue())
                            .endEntry();
                }
                batch.endMap()
                        .setBinary(GEOMETRY, (MemorySegment) row.get(GEOMETRY))
                        .setDouble(COVERING.xmin(), (Double) row.get(COVERING.xmin()))
                        .setDouble(COVERING.ymin(), (Double) row.get(COVERING.ymin()))
                        .setDouble(COVERING.xmax(), (Double) row.get(COVERING.xmax()))
                        .setDouble(COVERING.ymax(), (Double) row.get(COVERING.ymax()))
                        .endRow();
                writer.writeBatch(batch.build());
                rowNumber++;
                if (rowNumber % rowsPerGroup == 0) writer.flushRowGroup();
            }
        }
        return file;
    }

    private static Map<ColumnPath, Object> row(int id, Map<String, String> tags, double shift) {
        return Map.of(
                ID,
                id,
                OSM_TYPE,
                "node",
                TAGS,
                tags,
                GEOMETRY,
                Wkb.fromWkt("POLYGON ((%1$s 0,%2$s 0,%2$s 1,%1$s 1,%1$s 0))".formatted(shift, shift + 1)),
                COVERING.xmin(),
                shift,
                COVERING.ymin(),
                0d,
                COVERING.xmax(),
                shift + 1,
                COVERING.ymax(),
                1d);
    }

    private static ParquetSchema schema() {
        SchemaNode.Group bbox = new SchemaNode.Group(
                "bbox",
                Repetition.REQUIRED,
                List.of(dbl("xmin"), dbl("ymin"), dbl("xmax"), dbl("ymax")),
                Optional.empty(),
                -1);
        SchemaNode.Group entries = new SchemaNode.Group(
                "key_value", Repetition.REPEATED, List.of(string("key"), string("value")), Optional.empty(), -1);
        SchemaNode.Group tags = new SchemaNode.Group(
                "tags", Repetition.REQUIRED, List.of(entries), Optional.of(new LogicalType.MapType()), -1);
        return new ParquetSchema(new SchemaNode.Group(
                "schema",
                Repetition.REQUIRED,
                List.of(binary("geometry"), integer("id"), string("osm_type"), tags, bbox),
                Optional.empty(),
                -1));
    }

    private static SchemaNode.Primitive dbl(String name) {
        return primitive(name, PrimitiveKind.DOUBLE);
    }

    private static SchemaNode.Primitive binary(String name) {
        return primitive(name, PrimitiveKind.BYTE_ARRAY);
    }

    private static SchemaNode.Primitive integer(String name) {
        return primitive(name, PrimitiveKind.INT32);
    }

    private static SchemaNode.Primitive string(String name) {
        return new SchemaNode.Primitive(
                name,
                Repetition.REQUIRED,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.StringType()),
                -1);
    }

    private static SchemaNode.Primitive primitive(String name, PrimitiveKind kind) {
        return new SchemaNode.Primitive(name, Repetition.REQUIRED, kind, OptionalInt.empty(), Optional.empty(), -1);
    }

    private static Span span(Path file, int rowGroup, ColumnPath path) throws Exception {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            for (var chunk :
                    ParquetFormat.readFooter(source).rowGroups().get(rowGroup).columns()) {
                ColumnMetaData metadata = chunk.metaData().orElseThrow();
                if (path.equals(ColumnPath.of(metadata.pathInSchema()))) {
                    long start = metadata.dictionaryPageOffset().orElse(metadata.dataPageOffset());
                    return new Span(start, start + metadata.totalCompressedSize());
                }
            }
        }
        throw new AssertionError(path);
    }

    private record Span(long start, long end) {}

    private static final class StatefulProbe implements SpatialReadProbe {
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicBoolean concurrent = new AtomicBoolean();
        private final AtomicBoolean first = new AtomicBoolean(true);
        private final CountDownLatch overlappingEntry = new CountDownLatch(1);
        private final List<Double> rowEnvelopes = new CopyOnWriteArrayList<>();

        @Override
        public Decision probe(double minX, double minY, double maxX, double maxY) {
            enter();
            try {
                rowEnvelopes.add(minX);
                return Decision.keep();
            } finally {
                active.decrementAndGet();
            }
        }

        @Override
        public Decision probeRegion(double minX, double minY, double maxX, double maxY) {
            enter();
            try {
                return Decision.descend();
            } finally {
                active.decrementAndGet();
            }
        }

        boolean concurrentAccess() {
            return concurrent.get();
        }

        List<Double> rowEnvelopes() {
            return List.copyOf(rowEnvelopes);
        }

        private void enter() {
            if (active.incrementAndGet() > 1) {
                concurrent.set(true);
                overlappingEntry.countDown();
            }
            if (first.compareAndSet(true, false)) {
                try {
                    overlappingEntry.await(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        }
    }

    private static final class SubstitutingProbe implements SpatialReadProbe {
        private int substitutes;

        @Override
        public Decision probe(double minX, double minY, double maxX, double maxY) {
            return Decision.keep();
        }

        @Override
        public Decision probeRegion(double minX, double minY, double maxX, double maxY) {
            return Decision.descend();
        }

        @Override
        public Decision probeAcceptedRegion(double minX, double minY, double maxX, double maxY) {
            substitutes++;
            return Decision.substitute();
        }

        int substitutes() {
            return substitutes;
        }
    }

    /** Makes a later row group finish first when callers execute the two row groups concurrently. */
    private record DelayedFirstGeometrySource(ByteRangeSource delegate, Span firstGeometry) implements ByteRangeSource {

        @Override
        public long size() {
            return delegate.size();
        }

        @Override
        public int read(long offset, MemorySegment dst) {
            delayIfFirstGeometry(offset, dst.byteSize());
            return delegate.read(offset, dst);
        }

        @Override
        public BatchReadResult readFully(List<RangeRequest> requests) {
            for (RangeRequest request : requests) {
                delayIfFirstGeometry(request.range().offset(), request.range().length());
            }
            return delegate.readFully(requests);
        }

        private void delayIfFirstGeometry(long offset, long length) {
            if (offset >= firstGeometry.end() || firstGeometry.start() >= offset + length) return;
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    private static final class ConcurrentGeometrySource implements ByteRangeSource {
        private final ByteRangeSource delegate;
        private final List<Span> geometry;
        private final CyclicBarrier barrier = new CyclicBarrier(2);
        private final AtomicBoolean overlap = new AtomicBoolean();

        ConcurrentGeometrySource(ByteRangeSource delegate, List<Span> geometry) {
            this.delegate = delegate;
            this.geometry = geometry;
        }

        boolean overlapObserved() {
            return overlap.get();
        }

        @Override
        public long size() {
            return delegate.size();
        }

        @Override
        public int read(long offset, MemorySegment dst) {
            awaitIfGeometry(offset, dst.byteSize());
            return delegate.read(offset, dst);
        }

        @Override
        public BatchReadResult readFully(List<RangeRequest> requests) {
            for (RangeRequest request : requests) {
                awaitIfGeometry(request.range().offset(), request.range().length());
            }
            return delegate.readFully(requests);
        }

        private void awaitIfGeometry(long offset, long length) {
            if (geometry.stream().noneMatch(span -> offset < span.end() && span.start() < offset + length)) return;
            try {
                barrier.await(5, TimeUnit.SECONDS);
                overlap.set(true);
            } catch (Exception _) {
                // The assertion reports a serialized execution path.
            }
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
