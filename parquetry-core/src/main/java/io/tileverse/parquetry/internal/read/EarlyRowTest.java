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
package io.tileverse.parquetry.internal.read;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;

import lombok.NonNull;

/**
 * The test made by a fetch on the filter columns of a row group before it reads the other columns. When no row passes,
 * the fetch leaves the other columns unread. The test evaluates the conditions of {@link ScanStages#testedOnFetch}. It
 * stops at the first row passing them, and the masked scan of the read then evaluates the whole predicate.
 *
 * <p>The fetch threads of a read share one instance. It holds no mutable state.
 */
public final class EarlyRowTest {

    /**
     * The fewest bytes of other columns worth a test. A row group with a passing row pays the test with one more round
     * trip to the source, and a small read takes less time than the round trip. From a server with a first byte after
     * 1.2 s, a read testing row groups of 10 MiB took longer than a read without the test.
     */
    static final long MIN_BYTES_OF_OTHER_COLUMNS = 32L << 20;

    private final ScanStages stages;
    private final Set<ColumnPath> leaves;
    private final ParquetSchema fileSchema;
    private final ParquetSchema noOutputColumns;
    private final DecodeBufferAllocator decodeBufferAllocator;
    private final long minBytesOfOtherColumns;

    private EarlyRowTest(
            ScanStages stages,
            ParquetSchema fileSchema,
            DecodeBufferAllocator decodeBufferAllocator,
            long minBytesOfOtherColumns) {
        this.stages = stages;
        this.leaves = leavesOf(stages);
        this.fileSchema = fileSchema;
        this.noOutputColumns = fileSchema.project(Set.of());
        this.decodeBufferAllocator = decodeBufferAllocator;
        this.minBytesOfOtherColumns = minBytesOfOtherColumns;
    }

    /** The test of the row groups read by {@code scan}, or empty when none of its conditions can be tested early. */
    public static Optional<EarlyRowTest> of(
            @NonNull MaskedScan scan,
            @NonNull ParquetSchema fileSchema,
            @NonNull DecodeBufferAllocator decodeBufferAllocator) {
        return of(scan, fileSchema, decodeBufferAllocator, MIN_BYTES_OF_OTHER_COLUMNS);
    }

    static Optional<EarlyRowTest> of(
            MaskedScan scan,
            ParquetSchema fileSchema,
            DecodeBufferAllocator decodeBufferAllocator,
            long minBytesOfOtherColumns) {
        Optional<ScanStages> tested = scan.stages().testedOnFetch(fileSchema);
        return tested.map(
                stages -> new EarlyRowTest(stages, fileSchema, decodeBufferAllocator, minBytesOfOtherColumns));
    }

    private static Set<ColumnPath> leavesOf(ScanStages stages) {
        Set<ColumnPath> leaves = new HashSet<>();
        for (ScanStages.Stage stage : stages.stages()) {
            leaves.addAll(stage.leaves());
        }
        return Set.copyOf(leaves);
    }

    /** The columns read by the test. */
    Set<ColumnPath> leaves() {
        return leaves;
    }

    /** Whether the other columns of a fetch of {@code units} have enough bytes to be worth the test. */
    boolean isWorthIt(List<FetchUnit> units) {
        long bytesOfOtherColumns = 0;
        for (FetchUnit unit : units) {
            if (!leaves.contains(unit.path())) {
                bytesOfOtherColumns += unit.length();
            }
        }
        return bytesOfOtherColumns >= minBytesOfOtherColumns;
    }

    /**
     * Tests the rows of one row group. The result is empty when a row passes. Otherwise it is the reader standing for
     * the row group, with no batch to decode.
     *
     * @param chunks the chunks of {@link #leaves()}
     * @param mask the mask that narrowed the fetch of {@code chunks}, or empty for whole chunks
     * @param rowCount the rows of the row group
     */
    Optional<RejectedRowGroupReader> reject(List<FetchedColumnChunk> chunks, Optional<RowMask> mask, long rowCount) {
        long rowsToTest =
                mask.map(narrowed -> narrowed.survivingRows().totalRows()).orElse(rowCount);
        try (MaskedScanRowGroupReader rows = new MaskedScanRowGroupReader(
                decodeBufferAllocator,
                chunks,
                fileSchema,
                noOutputColumns,
                stages,
                OptionalInt.empty(),
                mask,
                BatchForm.LEVELS,
                Optional.empty(),
                rowsToTest)) {
            if (rows.hasMore()) {
                return Optional.empty();
            }
            return Optional.of(new RejectedRowGroupReader(rows.pageCounts(), rows.rowsProduced()));
        }
    }
}
