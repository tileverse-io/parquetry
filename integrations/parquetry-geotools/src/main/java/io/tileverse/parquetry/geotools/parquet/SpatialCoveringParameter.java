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
package io.tileverse.parquetry.geotools.parquet;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.geo.geoparquet.BboxCovering;
import io.tileverse.parquetry.schema.geo.geoparquet.SpatialCoveringOverrides;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Strict parser for the datastore's nested-path-safe spatial-coverings JSON parameter. */
final class SpatialCoveringParameter {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final List<String> KEYS = List.of("xmin", "ymin", "xmax", "ymax");

    private SpatialCoveringParameter() {}

    static SpatialCoveringOverrides parse(String text) throws IOException {
        if (text == null || text.isBlank()) return SpatialCoveringOverrides.NONE;
        try {
            JsonNode root = JSON.readTree(text);
            if (root == null || !root.isObject() || root.isEmpty()) {
                throw malformed("must be a non-empty JSON object keyed by geometry column");
            }
            Map<ColumnPath, BboxCovering> mappings = new LinkedHashMap<>();
            for (Map.Entry<String, JsonNode> geometryEntry : root.properties()) {
                JsonNode value = geometryEntry.getValue();
                if (!value.isObject() || !value.propertyNames().containsAll(KEYS) || value.size() != 4) {
                    throw malformed(
                            "geometry '" + geometryEntry.getKey() + "' must contain exactly xmin, ymin, xmax and ymax");
                }
                BboxCovering covering = new BboxCovering(
                        path(value.get("xmin"), "xmin"), path(value.get("xmax"), "xmax"),
                        path(value.get("ymin"), "ymin"), path(value.get("ymax"), "ymax"),
                        Optional.empty(), Optional.empty());
                mappings.put(ColumnPath.parse(geometryEntry.getKey()), covering);
            }
            return new SpatialCoveringOverrides(mappings);
        } catch (JacksonException | IllegalArgumentException e) {
            throw malformed(e.getMessage(), e);
        }
    }

    private static ColumnPath path(JsonNode node, String key) throws IOException {
        if (node == null || !node.isArray() || node.isEmpty()) {
            throw malformed("'" + key + "' must be a non-empty JSON array of path segments");
        }
        List<String> segments = new java.util.ArrayList<>(node.size());
        for (JsonNode segment : node) {
            if (!segment.isTextual() || segment.asText().isBlank()) {
                throw malformed("'" + key + "' path segments must be non-blank strings");
            }
            segments.add(segment.asText());
        }
        return ColumnPath.of(segments);
    }

    private static IOException malformed(String reason) {
        return new IOException("invalid spatial-coverings: " + reason);
    }

    private static IOException malformed(String reason, Throwable cause) {
        return new IOException("invalid spatial-coverings: " + reason, cause);
    }
}
