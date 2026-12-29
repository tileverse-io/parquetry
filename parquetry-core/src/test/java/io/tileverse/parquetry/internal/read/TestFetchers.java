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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;

import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.io.SegmentPool;
import io.tileverse.parquetry.observe.FetchAccumulator;
import io.tileverse.parquetry.runtime.DiskBudget;
import io.tileverse.parquetry.runtime.FetchBudget;
import io.tileverse.parquetry.schema.ParquetSchema;

/**
 * Builds {@link RowGroupFetcher}s for tests over a caller-supplied {@link SegmentPool}, wrapping it in a
 * {@link FetchBufferAllocator} backed by an ample fetch budget. With ample budget the mandatory path takes the RAM
 * branch and goes straight to {@code pool}, preserving each test's pool accounting; the disk-spill arm exists but is
 * never reached.
 */
public final class TestFetchers {

    private static final long AMPLE_FETCH_BUDGET = 1L << 30;
    private static final long AMPLE_DISK_BUDGET = 1L << 30;

    private TestFetchers() {}

    public static RowGroupFetcher over(
            ByteRangeSource source, ParquetSchema fileSchema, ParquetSchema projectedSchema, SegmentPool pool) {
        return over(source, fileSchema, projectedSchema, pool, FetchAccumulator.NONE);
    }

    static RowGroupFetcher over(
            ByteRangeSource source,
            ParquetSchema fileSchema,
            ParquetSchema projectedSchema,
            SegmentPool pool,
            FetchAccumulator accumulator) {
        FetchSpillStore spillStore = new FetchSpillStore(spillDir(), DiskBudget.ofBytes(AMPLE_DISK_BUDGET));
        FetchBudget budget = FetchBudget.ofBytes(AMPLE_FETCH_BUDGET);
        return over(source, fileSchema, projectedSchema, pool, accumulator, budget, spillStore, Duration.ZERO);
    }

    /**
     * A fetcher whose mandatory fetches reserve against {@code budget}, wait up to {@code mandatoryBufferWait} for room
     * and spill through {@code spillStore}.
     */
    @SuppressWarnings("java:S107") // test factory: one knob per collaborator of the fetcher under test
    static RowGroupFetcher over(
            ByteRangeSource source,
            ParquetSchema fileSchema,
            ParquetSchema projectedSchema,
            SegmentPool pool,
            FetchAccumulator accumulator,
            FetchBudget budget,
            FetchSpillStore spillStore,
            Duration mandatoryBufferWait) {
        FetchBufferAllocator allocator = new FetchBufferAllocator(pool, budget, spillStore, mandatoryBufferWait);
        return new RowGroupFetcher(
                source,
                fileSchema,
                projectedSchema,
                pool,
                allocator,
                accumulator,
                PageIndexLearner.NONE,
                Optional.empty());
    }

    /** A fetcher over the whole of {@code schema}, handing the row groups fetched whole to {@code learner}. */
    static RowGroupFetcher learning(
            ByteRangeSource source, ParquetSchema schema, SegmentPool pool, PageIndexLearner learner) {
        FetchSpillStore spillStore = new FetchSpillStore(spillDir(), DiskBudget.ofBytes(AMPLE_DISK_BUDGET));
        FetchBudget budget = FetchBudget.ofBytes(AMPLE_FETCH_BUDGET);
        FetchBufferAllocator allocator = new FetchBufferAllocator(pool, budget, spillStore, Duration.ZERO);
        return new RowGroupFetcher(
                source, schema, schema, pool, allocator, FetchAccumulator.NONE, learner, Optional.empty());
    }

    /**
     * A fetcher over the whole of {@code schema}, testing the rows of {@code scan} on the filter columns first when the
     * other columns have {@code minBytesOfOtherColumns} or more.
     */
    static RowGroupFetcher testingFirst(
            ByteRangeSource source,
            ParquetSchema schema,
            SegmentPool pool,
            PageIndexLearner learner,
            MaskedScan scan,
            long minBytesOfOtherColumns) {
        FetchSpillStore spillStore = new FetchSpillStore(spillDir(), DiskBudget.ofBytes(AMPLE_DISK_BUDGET));
        FetchBudget budget = FetchBudget.ofBytes(AMPLE_FETCH_BUDGET);
        FetchBufferAllocator allocator = new FetchBufferAllocator(pool, budget, spillStore, Duration.ZERO);
        Optional<EarlyRowTest> test = EarlyRowTest.of(scan, schema, TestDecodeBuffers.ample(), minBytesOfOtherColumns);
        return new RowGroupFetcher(source, schema, schema, pool, allocator, FetchAccumulator.NONE, learner, test);
    }

    private static Path spillDir() {
        try {
            Path dir = Files.createTempDirectory("parquetry-test-fetch-spill-");
            dir.toFile().deleteOnExit();
            return dir;
        } catch (IOException e) {
            throw new UncheckedIOException("Could not create a temp spill directory for a test fetcher", e);
        }
    }
}
