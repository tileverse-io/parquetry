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

import io.tileverse.parquetry.columnar.ParquetRecordBatch;

import lombok.NonNull;

/**
 * The reader of a row group without a row passing the {@link EarlyRowTest} of its fetch. It has no batch, and reports
 * the pages and the rows decoded by the test. The time of the test is part of the fetch time of the row group.
 *
 * @param pageCounts the data pages decoded and skipped by the test
 * @param rowsProduced the rows decoded by the test
 */
record RejectedRowGroupReader(@NonNull BatchRowGroupReader.PageCounts pageCounts, long rowsProduced)
        implements RowGroupReader {

    @Override
    public boolean hasMore() {
        return false;
    }

    @Override
    public ParquetRecordBatch nextBatch() {
        throw new IllegalStateException("No more rows to read");
    }

    @Override
    public void close() {
        // holds nothing: the fetch released its buffer
    }
}
