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
package io.tileverse.parquetry.testsupport;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.tileverse.parquetry.record.ParquetRecord;

/**
 * Turns a row into plain Java values that compare with {@code equals}: a map from column name to value for a record, a
 * list for a list, a map for a map, and hex text for a binary value. Two reads of the same rows give equal plain rows.
 */
public final class PlainRecords {

    private PlainRecords() {}

    /** The columns of {@code row} in order, nested records included, as plain values. */
    public static Map<String, Object> of(ParquetRecord row) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (int column = 0; column < row.columnCount(); column++) {
            values.put(row.columnPath(column).dot(), plain(row.get(column)));
        }
        return values;
    }

    private static Object plain(Object value) {
        return switch (value) {
            case null -> null;
            case MemorySegment segment -> HexFormat.of().formatHex(segment.toArray(ValueLayout.JAVA_BYTE));
            case ParquetRecord nested -> of(nested);
            case List<?> list -> list.stream().map(PlainRecords::plain).toList();
            case Map<?, ?> map -> plainMap(map);
            default -> value;
        };
    }

    private static Map<Object, Object> plainMap(Map<?, ?> map) {
        Map<Object, Object> values = new LinkedHashMap<>();
        map.forEach((key, value) -> values.put(plain(key), plain(value)));
        return values;
    }
}
