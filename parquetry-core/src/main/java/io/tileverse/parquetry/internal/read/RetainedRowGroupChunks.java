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

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import io.tileverse.parquetry.schema.ColumnPath;

/** Query-scoped ownership transfer for chunks shared by predicate refinement and output materialization. */
public final class RetainedRowGroupChunks implements AutoCloseable {

    public enum Mode {
        NONE,
        CAPTURE,
        REUSE
    }

    private final Set<ColumnPath> paths;
    private final Map<Integer, RowGroupFetch> retained = new HashMap<>();

    public RetainedRowGroupChunks(Set<ColumnPath> paths) {
        this.paths = Set.copyOf(paths);
    }

    synchronized void capture(int rowGroup, RowGroupFetch fetch, Set<ColumnPath> completePaths) {
        Set<ColumnPath> reusable = new java.util.HashSet<>(paths);
        reusable.retainAll(completePaths);
        RowGroupFetch held = fetch.retain(reusable);
        if (held != null) {
            RowGroupFetch previous = retained.put(rowGroup, held);
            if (previous != null) previous.close();
        }
    }

    synchronized Set<ColumnPath> available(int rowGroup) {
        RowGroupFetch fetch = retained.get(rowGroup);
        if (fetch == null) return Set.of();
        return fetch.columns().stream().map(FetchedColumnChunk::path).collect(java.util.stream.Collectors.toSet());
    }

    synchronized RowGroupFetch take(int rowGroup) {
        return retained.remove(rowGroup);
    }

    public synchronized void discard(int rowGroup) {
        RowGroupFetch fetch = retained.remove(rowGroup);
        if (fetch != null) fetch.close();
    }

    @Override
    public synchronized void close() {
        retained.values().forEach(RowGroupFetch::close);
        retained.clear();
    }
}
