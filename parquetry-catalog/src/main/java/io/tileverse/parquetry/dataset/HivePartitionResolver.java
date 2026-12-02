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
package io.tileverse.parquetry.dataset;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Parses the Hive {@code key=value} directory segments of a file path into an ordered map. The path of a file is its
 * relative path, optionally preceded by the path of the listing root. The listing is the discovery mechanism; this only
 * reads the path. A file with no {@code key=value} directory has no partitions. The file name is never a partition
 * segment.
 *
 * <p>The segments are the literal folder names of the store, as written in the listing. The root is a URI, and its
 * escaping is not part of a folder name: the root {@code file:///d/my%20data/} has the folder {@code my data}.
 */
public final class HivePartitionResolver {

    private HivePartitionResolver() {}

    /**
     * The {@code key=value} directory segments of {@code relativePath}, in order, percent-decoded; empty when there are
     * none.
     */
    public static Map<String, String> partitionValues(String relativePath) {
        return valuesOf(directorySegments(relativePath));
    }

    /**
     * The {@code key=value} directory segments of a file below {@code root}, in order, percent-decoded; empty when
     * there are none. The segments of the root path come first. A key present twice takes its last value.
     */
    public static Map<String, String> partitionValues(URI root, String relativePath) {
        return valuesOf(directorySegments(root, relativePath));
    }

    /**
     * The directory segments of a file below {@code root}: the non-empty segments of the root path, followed by the
     * directory segments of {@code relativePath}. The root is a directory, and its last segment counts. The root path
     * is decoded from the URI escaping. Its segments are then in the same form as the listed relative paths, the folder
     * names of the store.
     */
    public static List<String> directorySegments(URI root, String relativePath) {
        List<String> segments = new ArrayList<>(nonEmptySegments(root.getPath()));
        segments.addAll(directorySegments(relativePath));
        return segments;
    }

    /**
     * The non-empty directory segments of {@code relativePath}, in order. The last segment is the file name and is not
     * part of the result.
     */
    public static List<String> directorySegments(String relativePath) {
        List<String> segments = nonEmptySegments(relativePath);
        if (segments.isEmpty()) {
            return segments;
        }
        return segments.subList(0, segments.size() - 1);
    }

    /**
     * Whether the directory segment {@code segment} is a Hive partition segment: a non-empty key, then {@code =}, then
     * a non-empty value. The value may hold more {@code =} characters.
     */
    public static boolean isPartitionSegment(String segment) {
        int eq = segment.indexOf('=');
        return eq > 0 && eq < segment.length() - 1;
    }

    private static Map<String, String> valuesOf(List<String> directories) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String part : directories) {
            if (isPartitionSegment(part)) {
                int eq = part.indexOf('=');
                String key = part.substring(0, eq);
                String value = percentDecode(part.substring(eq + 1));
                values.put(key, value);
            }
        }
        return values;
    }

    /**
     * Decodes the {@code %HH} escapes of a folder value, as UTF-8. A {@code %} without two hex digits after it is a
     * percent sign, and a {@code +} is a plus sign: a folder name is not an HTML form.
     */
    private static String percentDecode(String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        byte[] escaped = value.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream decoded = new ByteArrayOutputStream(escaped.length);
        int index = 0;
        while (index < escaped.length) {
            if (isEscape(escaped, index)) {
                int high = HexFormat.fromHexDigit(escaped[index + 1]);
                int low = HexFormat.fromHexDigit(escaped[index + 2]);
                decoded.write((high << 4) | low);
                index += 3;
            } else {
                decoded.write(escaped[index]);
                index++;
            }
        }
        return decoded.toString(StandardCharsets.UTF_8);
    }

    private static boolean isEscape(byte[] escaped, int index) {
        boolean hasTwoDigits = index + 2 < escaped.length;
        return escaped[index] == '%'
                && hasTwoDigits
                && HexFormat.isHexDigit(escaped[index + 1])
                && HexFormat.isHexDigit(escaped[index + 2]);
    }

    private static List<String> nonEmptySegments(String path) {
        if (path == null) {
            return List.of();
        }
        return Arrays.stream(path.split("/")).filter(s -> !s.isEmpty()).toList();
    }
}
