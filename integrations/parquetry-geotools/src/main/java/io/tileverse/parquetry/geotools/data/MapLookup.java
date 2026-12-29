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
package io.tileverse.parquetry.geotools.data;

import java.util.Optional;

import io.tileverse.parquetry.filter.MatchAction;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.schema.ColumnPath;

/**
 * The value of one key of a map attribute, written {@code mapGet(attribute, 'key')} in a filter. A Parquet file stores
 * the keys of a map in one repeated column and the values in another.
 *
 * <p>The predicates built here test each of the two columns on its own. They hold for all the rows where the key has
 * the value. They also hold for a row with the key in one entry and the value in another, and the filter must still run
 * on the rows read.
 *
 * @param keys the column of the keys, a string column
 * @param values the column of the values when it is a string column, empty for the other types
 * @param key the key looked up
 */
record MapLookup(ColumnPath keys, Optional<ColumnPath> values, String key) {

    /** The name of the GeoTools function looking up a key in a map. */
    static final String FUNCTION_NAME = "mapGet";

    /** Holds for the rows with the key in the map. */
    Predicate hasKey() {
        Predicate sameKey = Pred.col(keys).eq(key);
        return anyEntry(sameKey);
    }

    /** Holds for the rows with the key in the map and {@code text} among its values. */
    Predicate hasKeyAndValue(String text) {
        if (values.isEmpty()) {
            return hasKey();
        }
        Predicate sameValue = Pred.col(values.orElseThrow()).eq(text);
        return Pred.and(hasKey(), anyEntry(sameValue));
    }

    private static Predicate anyEntry(Predicate test) {
        return new Predicate.Quantified(MatchAction.ANY, test);
    }
}
