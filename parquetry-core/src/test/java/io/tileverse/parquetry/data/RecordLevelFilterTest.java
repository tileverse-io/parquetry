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

import static io.tileverse.parquetry.filter.Pred.col;
import static org.assertj.core.api.Assertions.assertThat;

import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.tileverse.parquetry.data.WriteOptions.RowGroupSize;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.internal.write.WriteFixtures;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.testsupport.RecordingByteRangeSource;

/**
 * Verifies that {@code read(predicate, ...)} returns only rows that satisfy the predicate, not merely the rows in the
 * row groups and pages that survive metadata pruning. The fixture packs four rows into a single row group whose
 * {@code pop} statistics span the threshold, so the metadata tiers cannot prune any of them; only record-level
 * evaluation yields the correct result.
 *
 * <p>A second fixture has a column large enough for a fetch to test the filter column of a row group first.
 */
class RecordLevelFilterTest {

    private static final ColumnPath POP = ColumnPath.of("pop");
    private static final ColumnPath ID = ColumnPath.of("id");
    private static final ColumnPath IMAGE = ColumnPath.of("image");
    private static final int IMAGE_BYTES = 8 << 20;
    private static final int ROWS_PER_LARGE_GROUP = 4;

    @TempDir
    Path tempDir;

    @Test
    void readAppliesTheRecordLevelPredicate() throws Exception {
        Path file = writeFixture();
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader dataset = ParquetFileReader.open(source);
            try (Stream<ParquetRecord> rows =
                    dataset.read(col("pop").gt(1_000_000), Projection.ALL, ReadOptions.DEFAULTS)) {
                List<Integer> ids = rows.map(r -> r.getInt(ID)).sorted().toList();
                assertThat(ids).containsExactly(2, 4);
            }
        }
    }

    @Test
    void recordLevelPredicateUsesColumnsOutsideTheProjection() throws Exception {
        Path file = writeFixture();
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader dataset = ParquetFileReader.open(source);
            Projection idOnly = Projection.ofPhysical(Set.of(ID));
            try (Stream<ParquetRecord> rows = dataset.read(col("pop").gt(1_000_000), idOnly, ReadOptions.DEFAULTS)) {
                List<Integer> ids = rows.map(r -> r.getInt(ID)).sorted().toList();
                assertThat(ids).containsExactly(2, 4);
            }
        }
    }

    @Test
    void disablingTheRecordLevelFilterFallsBackToPushdownOnly() throws Exception {
        Path file = writeFixture();
        ReadOptions pushdownOnly =
                ReadOptions.builder().useRecordLevelFilter(false).build();
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader dataset = ParquetFileReader.open(source);
            try (Stream<ParquetRecord> rows = dataset.read(col("pop").gt(1_000_000), Projection.ALL, pushdownOnly)) {
                assertThat(rows.count()).isEqualTo(4L);
            }
        }
    }

    // Both row groups can hold pop = 5 by their statistics, and only the second one does.
    @Test
    void largeColumnsOfOtherGroupsStayUnread() throws Exception {
        Path file = writeLargeColumnFixture();
        try (RecordingByteRangeSource source = new RecordingByteRangeSource(ByteRangeSource.ofFile(file))) {
            ParquetFileReader dataset = ParquetFileReader.open(source);
            source.reset();

            try (Stream<ParquetRecord> rows = dataset.read(col("pop").eq(5), Projection.ALL, ReadOptions.DEFAULTS)) {
                List<ParquetRecord> matching = rows.toList();
                assertThat(matching).extracting(row -> row.getInt(ID)).containsExactly(6);
                assertThat(((MemorySegment) matching.getFirst().get(IMAGE)).byteSize())
                        .isEqualTo(IMAGE_BYTES);
            }

            long groupOfImages = (long) ROWS_PER_LARGE_GROUP * IMAGE_BYTES;
            assertThat(source.bytesReadIn(0, source.size())).isBetween(groupOfImages, groupOfImages + IMAGE_BYTES);
            assertThat(dataset.count(col("pop").eq(5), ReadOptions.DEFAULTS)).isEqualTo(1L);
        }
    }

    /** Two row groups of four rows, each with {@code pop} from 0 to 10 and images of 8 MiB. */
    private Path writeLargeColumnFixture() throws Exception {
        SchemaNode image = WriteFixtures.requiredLeaf("image", PrimitiveKind.BYTE_ARRAY);
        ParquetSchema schema = WriteFixtures.schemaOf(requiredInt32("pop"), requiredInt32("id"), image);
        WriteOptions options = WriteOptions.builder()
                .tempDir(tempDir)
                .defaultCompression(Compression.uncompressed())
                .rowGroupSize(RowGroupSize.rows(ROWS_PER_LARGE_GROUP))
                .build();
        int[] pops = {0, 4, 6, 10, 0, 5, 6, 10};
        Path file = tempDir.resolve("large-column.parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(file), schema, options)) {
            for (int first = 0; first < pops.length; first += ROWS_PER_LARGE_GROUP) {
                List<Map<ColumnPath, Object>> rows = new ArrayList<>();
                for (int row = first; row < first + ROWS_PER_LARGE_GROUP; row++) {
                    MemorySegment bytes = MemorySegment.ofArray(new byte[IMAGE_BYTES]);
                    bytes.fill((byte) row);
                    rows.add(Map.of(POP, pops[row], ID, row + 1, IMAGE, bytes));
                }
                writer.writeBatch(WriteFixtures.batch(schema, rows));
            }
        }
        return file;
    }

    private Path writeFixture() throws Exception {
        Path file = tempDir.resolve("record-filter.parquet");
        ParquetSchema schema = flatSchema(requiredInt32("pop"), requiredInt32("id"));
        WriteOptions options = WriteOptions.builder().tempDir(tempDir).build();
        List<Map<ColumnPath, Object>> rows =
                List.of(row(500_000, 1), row(1_500_000, 2), row(800_000, 3), row(2_000_000, 4));
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(file), schema, options)) {
            writer.writeBatch(WriteFixtures.batch(schema, rows));
        }
        return file;
    }

    private static ParquetSchema flatSchema(SchemaNode.Primitive... leaves) {
        List<SchemaNode> children = Stream.of(leaves).map(f -> (SchemaNode) f).toList();
        SchemaNode.Group root = new SchemaNode.Group("schema", Repetition.REQUIRED, children, Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    private static SchemaNode.Primitive requiredInt32(String name) {
        return new SchemaNode.Primitive(
                name, Repetition.REQUIRED, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), -1);
    }

    private static Map<ColumnPath, Object> row(int pop, int id) {
        return Map.of(POP, pop, ID, id);
    }
}
