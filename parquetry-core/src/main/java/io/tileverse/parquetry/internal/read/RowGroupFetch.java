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

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.tileverse.parquetry.io.SegmentPool.Pooled;

import lombok.NonNull;

/**
 * The fetch buffer and column views for one row group. Owns the pooled segments borrowed for its ranges;
 * {@link #close()} returns them to the pool and releases the budget reservation. The {@link FetchedColumnChunk} views
 * it exposes share these segments and are valid only until close. Close is idempotent.
 */
public final class RowGroupFetch implements AutoCloseable {

    private final List<FetchedColumnChunk> columns;
    private final List<SharedBuffers> owners;
    private final long fetchNanos;
    private boolean closed;

    RowGroupFetch(
            @NonNull List<Pooled> buffers,
            @NonNull List<FetchedColumnChunk> columns,
            @NonNull BudgetReservation reservation,
            long fetchNanos) {
        this.columns = List.copyOf(columns);
        this.owners = List.of(new SharedBuffers(buffers, reservation));
        this.fetchNanos = fetchNanos;
    }

    private RowGroupFetch(List<FetchedColumnChunk> columns, List<SharedBuffers> owners, long fetchNanos) {
        this.columns = List.copyOf(columns);
        this.owners = List.copyOf(owners);
        this.fetchNanos = fetchNanos;
    }

    RowGroupFetch retain(Set<io.tileverse.parquetry.schema.ColumnPath> paths) {
        List<FetchedColumnChunk> retained =
                columns.stream().filter(column -> paths.contains(column.path())).toList();
        if (retained.isEmpty()) {
            return null;
        }
        owners.forEach(SharedBuffers::retain);
        return new RowGroupFetch(retained, owners, 0L);
    }

    static RowGroupFetch combine(RowGroupFetch fetched, RowGroupFetch retained) {
        if (retained == null) {
            return fetched;
        }
        if (fetched == null) {
            return retained;
        }
        java.util.Map<io.tileverse.parquetry.schema.ColumnPath, FetchedColumnChunk> byPath = new java.util.HashMap<>();
        retained.columns.forEach(column -> byPath.put(column.path(), column));
        fetched.columns.forEach(column -> byPath.put(column.path(), column));
        List<FetchedColumnChunk> ordered = new java.util.ArrayList<>(byPath.values());
        List<SharedBuffers> allOwners = new java.util.ArrayList<>(retained.owners);
        allOwners.addAll(fetched.owners);
        retained.closed = true;
        fetched.closed = true;
        return new RowGroupFetch(ordered, allOwners, fetched.fetchNanos);
    }

    RowGroupFetch reorder(List<FetchedColumnChunk> ordered) {
        return new RowGroupFetch(ordered, owners, fetchNanos);
    }

    /** The projected column chunk views, in projected-leaf order. */
    public List<FetchedColumnChunk> columns() {
        return columns;
    }

    /**
     * Nanoseconds the fetch spent reading and slicing this row group, or zero when the observer did not opt into
     * timings. Final, published to the consumer through the prefetcher's future join.
     */
    public long fetchNanos() {
        return fetchNanos;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        owners.forEach(SharedBuffers::release);
    }

    private static final class SharedBuffers {
        private final List<Pooled> buffers;
        private final BudgetReservation reservation;
        private final AtomicInteger references = new AtomicInteger(1);

        SharedBuffers(List<Pooled> buffers, BudgetReservation reservation) {
            this.buffers = List.copyOf(buffers);
            this.reservation = reservation;
        }

        void retain() {
            references.incrementAndGet();
        }

        void release() {
            if (references.decrementAndGet() != 0) {
                return;
            }
            for (Pooled buffer : buffers) {
                try {
                    buffer.close();
                } catch (RuntimeException _) {
                    // best-effort release
                }
            }
            reservation.release();
        }
    }
}
