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

import java.util.Optional;
import java.util.OptionalInt;

import io.tileverse.parquetry.filter.SpatialReadProbe;
import io.tileverse.parquetry.observe.QueryObserver;
import io.tileverse.parquetry.runtime.ParquetRuntime;

import lombok.NonNull;

/**
 * Per-call query and output policy for a single {@code ParquetSource.read()} call. Read resources and I/O tuning (the
 * segment pool, fetch/decode/disk budgets, decode executor, spill settings, and prefetch tuning) live on
 * {@link ParquetRuntime}, bound once at {@code ParquetSource.open(...)}, not here.
 *
 * <p>Filter toggles default to ON; turn them off to bypass a tier (useful for measuring effectiveness or working around
 * a known-bad statistic). The {@code queryObserver} receives query and row-group boundary callbacks as the read runs;
 * it defaults to {@link QueryObserver#NONE} (no-op).
 *
 * <p>Reads execute synchronously on the caller's thread. Callers that want parallelism issue concurrent
 * {@code read(...)} calls against the dataset (which is thread-safe), or wrap the returned
 * {@link java.util.stream.Stream} themselves. Caching or prefetching of column-chunk bytes belongs to the
 * {@link io.tileverse.parquetry.io.ByteRangeSource} implementation, not the reader.
 *
 * @param useStatsFilter run the STATS tier
 * @param useColumnIndexFilter run the COLUMN_INDEX tier. When off, the read neither learns pages from page headers nor
 *     uses the pages learned by earlier reads
 * @param useBloomFilter run the BLOOM_FILTER tier (when loaded)
 * @param useRecordLevelFilter run the RECORD_LEVEL tier inline during record assembly
 * @param usePageNarrowedFetch when the decode side qualifies a row group for page-skip, fetch only the surviving page
 *     runs, plus the dictionary prefix unless each fetched page is known not to use it. A column keeping each of its
 *     pages fetches its whole chunk. When off, fetches stay whole-chunk while decode-side page skip continues
 *     unchanged. A page left out of the fetch is never header-walked either, hence it counts toward neither
 *     {@code pagesDecoded} nor {@code pagesPruned} in the read stats (see
 *     {@link io.tileverse.parquetry.observe.RowGroupRead})
 * @param readStrategy physical execution strategy. Defaults to {@link ReadStrategy#SINGLE_PASS}; staged predicate-first
 *     acquisition and late materialization are explicitly opt-in
 * @param queryObserver receives query and row-group boundary callbacks; never {@code null} (defaults to
 *     {@link QueryObserver#NONE})
 * @param batchSize maximum row count per emitted batch on the {@code readBatches(...)} path; empty means each batch is
 *     bounded only by the natural page row count
 * @param spatialReadProbe A stateful, single-use spatial decimation probe consulted per structural unit during the
 *     read; empty by default. Never share a probe-bearing options instance across concurrent reads; {@code DEFAULTS}
 *     never holds one.
 */
public record ReadOptions(
        boolean useStatsFilter,
        boolean useColumnIndexFilter,
        boolean useBloomFilter,
        boolean useRecordLevelFilter,
        boolean usePageNarrowedFetch,
        @NonNull ReadStrategy readStrategy,
        @NonNull QueryObserver queryObserver,
        @NonNull OptionalInt batchSize,
        @NonNull Optional<SpatialReadProbe> spatialReadProbe) {

    public ReadOptions {
        if (batchSize.isPresent() && batchSize.getAsInt() <= 0) {
            throw new IllegalArgumentException("batchSize must be > 0 when present, got " + batchSize.getAsInt());
        }
    }

    /**
     * Source-compatible constructor retaining the pre-strategy signature. It selects the original single-pass execution
     * strategy.
     */
    public ReadOptions(
            boolean useStatsFilter,
            boolean useColumnIndexFilter,
            boolean useBloomFilter,
            boolean useRecordLevelFilter,
            boolean usePageNarrowedFetch,
            QueryObserver queryObserver,
            OptionalInt batchSize,
            Optional<SpatialReadProbe> spatialReadProbe) {
        this(
                useStatsFilter,
                useColumnIndexFilter,
                useBloomFilter,
                useRecordLevelFilter,
                usePageNarrowedFetch,
                ReadStrategy.SINGLE_PASS,
                queryObserver,
                batchSize,
                spatialReadProbe);
    }

    /** Sensible defaults: all tiers on, no observer, natural batch size. */
    public static final ReadOptions DEFAULTS = builder().build();

    public static Builder builder() {
        return new Builder();
    }

    /**
     * A {@link Builder} pre-populated with this instance's field values. Mutating one field and calling {@code build()}
     * yields a copy differing only in that field.
     */
    public Builder toBuilder() {
        Builder builder = new Builder();
        builder.useStatsFilter = useStatsFilter;
        builder.useColumnIndexFilter = useColumnIndexFilter;
        builder.useBloomFilter = useBloomFilter;
        builder.useRecordLevelFilter = useRecordLevelFilter;
        builder.usePageNarrowedFetch = usePageNarrowedFetch;
        builder.readStrategy = readStrategy;
        builder.queryObserver = queryObserver;
        builder.batchSize = batchSize;
        builder.spatialReadProbe = spatialReadProbe;
        return builder;
    }

    /** Fluent builder for {@link ReadOptions}. */
    public static final class Builder {

        private boolean useStatsFilter = true;
        private boolean useColumnIndexFilter = true;
        private boolean useBloomFilter = true;
        private boolean useRecordLevelFilter = true;
        private boolean usePageNarrowedFetch = true;
        private ReadStrategy readStrategy = ReadStrategy.SINGLE_PASS;
        private QueryObserver queryObserver = QueryObserver.NONE;
        private OptionalInt batchSize = OptionalInt.empty();
        private Optional<SpatialReadProbe> spatialReadProbe = Optional.empty();

        private Builder() {}

        public Builder useStatsFilter(boolean v) {
            this.useStatsFilter = v;
            return this;
        }

        public Builder useColumnIndexFilter(boolean v) {
            this.useColumnIndexFilter = v;
            return this;
        }

        public Builder useBloomFilter(boolean v) {
            this.useBloomFilter = v;
            return this;
        }

        public Builder useRecordLevelFilter(boolean v) {
            this.useRecordLevelFilter = v;
            return this;
        }

        public Builder usePageNarrowedFetch(boolean v) {
            this.usePageNarrowedFetch = v;
            return this;
        }

        /** Selects the physical execution strategy; the default is the original single-pass pipeline. */
        public Builder readStrategy(@NonNull ReadStrategy strategy) {
            this.readStrategy = strategy;
            return this;
        }

        public Builder queryObserver(@NonNull QueryObserver v) {
            this.queryObserver = v;
            return this;
        }

        /**
         * Caps the row count of every emitted batch on the {@code readBatches(...)} path. Pass a positive integer to
         * enable; the default leaves batches bounded only by the natural page row count. Has no effect on the row-API
         * {@code read(...)} path - that path flattens batches into rows regardless.
         */
        public Builder batchSize(int maxRows) {
            if (maxRows <= 0) {
                throw new IllegalArgumentException("batchSize must be > 0, got " + maxRows);
            }
            this.batchSize = OptionalInt.of(maxRows);
            return this;
        }

        /**
         * Installs a stateful, single-use spatial decimation probe consulted per structural unit during the read. The
         * resulting options instance must not be shared across concurrent reads.
         */
        public Builder spatialReadProbe(@NonNull SpatialReadProbe probe) {
            this.spatialReadProbe = Optional.of(probe);
            return this;
        }

        public ReadOptions build() {
            return new ReadOptions(
                    useStatsFilter,
                    useColumnIndexFilter,
                    useBloomFilter,
                    useRecordLevelFilter,
                    usePageNarrowedFetch,
                    readStrategy,
                    queryObserver,
                    batchSize,
                    spatialReadProbe);
        }
    }
}
