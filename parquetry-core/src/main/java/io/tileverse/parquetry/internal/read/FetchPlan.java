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
import java.util.Optional;
import java.util.Set;

import io.tileverse.parquetry.schema.ColumnPath;

import lombok.NonNull;

/**
 * One row group's byte ranges to read: exactly the bytes named by the plan, with no hole bridged. Built by
 * {@link RowGroupFetcher#planFor(RowGroupSurvivor, java.util.Optional)}, the only producer, which orders the units by
 * file offset. The fetch relies on that order both to lay the units out in one buffer and to keep each column's runs in
 * data-page ordinal order.
 *
 * @param units the ranges to read, ordered by file offset
 * @param mask the mask narrowing the plan, or empty for a plan reading each chunk whole, in one unit. A plan built with
 *     a mask keeps it, even when each of its units is a whole chunk.
 * @param dictionariesLeftOut the narrowed columns with a dictionary used by no fetched page. The plan holds no unit for
 *     such a dictionary.
 * @param testedFirst the columns read and tested before the others, or empty when the fetch reads all the columns at
 *     once. The units of the other columns are read only when a row passes the {@link EarlyRowTest} of the read.
 */
public record FetchPlan(
        @NonNull List<FetchUnit> units,
        @NonNull Optional<RowMask> mask,
        @NonNull Set<ColumnPath> dictionariesLeftOut,
        @NonNull Set<ColumnPath> testedFirst) {

    public FetchPlan {
        units = List.copyOf(units);
        dictionariesLeftOut = Set.copyOf(dictionariesLeftOut);
        testedFirst = Set.copyOf(testedFirst);
    }

    /** Whether the plan was built without a mask and reads each chunk whole. */
    public boolean unmasked() {
        return mask.isEmpty();
    }

    /**
     * The bytes requested by the plan: the size of the single pooled buffer borrowed by one fetch. A unit read on
     * demand counts too, and the units read after a test. Their room in that buffer is what lets the fetch read them
     * without asking for memory.
     */
    public long requestedBytes() {
        long total = 0;
        for (FetchUnit unit : units) {
            total += unit.length();
        }
        return total;
    }

    /**
     * The bytes from the first to the last requested byte, holes included. A speculative prefetch reserves this many
     * bytes against the fetch budget.
     */
    public long spanBytes() {
        if (units.isEmpty()) {
            return 0;
        }
        long lowest = Long.MAX_VALUE;
        long highest = Long.MIN_VALUE;
        for (FetchUnit unit : units) {
            lowest = Math.min(lowest, unit.fileOffset());
            highest = Math.max(highest, unit.fileOffset() + unit.length());
        }
        return highest - lowest;
    }
}
