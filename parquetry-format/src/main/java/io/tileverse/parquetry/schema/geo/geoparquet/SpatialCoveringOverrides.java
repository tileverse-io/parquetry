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
package io.tileverse.parquetry.schema.geo.geoparquet;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.SchemaNode;

/**
 * Explicit, per-geometry associations with physical bbox leaves.
 *
 * <p>An override is a trusted assertion that every usable bbox conservatively contains its geometry in the geometry's
 * coordinate space. It does not change CRS or axis order and it is not inferred from column names.
 */
public record SpatialCoveringOverrides(Map<ColumnPath, BboxCovering> byGeometry) {

    public static final SpatialCoveringOverrides NONE = new SpatialCoveringOverrides(Map.of());

    public SpatialCoveringOverrides {
        Objects.requireNonNull(byGeometry, "byGeometry");
        byGeometry = Map.copyOf(byGeometry);
    }

    public Optional<BboxCovering> coveringOf(ColumnPath geometry) {
        return Optional.ofNullable(byGeometry.get(geometry));
    }

    /** Validates every configured association against one physical file schema and its GeoParquet metadata. */
    public void validate(ParquetSchema schema, Optional<GeoParquetMetadata> geo) {
        for (Map.Entry<ColumnPath, BboxCovering> entry : byGeometry.entrySet()) {
            ColumnPath geometry = entry.getKey();
            BboxCovering configured = entry.getValue();
            SchemaNode geometryNode = schema.find(geometry)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "spatial-coverings geometry column '" + geometry.dot() + "' does not exist"));
            if (!(geometryNode instanceof SchemaNode.Primitive primitive)
                    || (primitive.kind() != PrimitiveKind.BYTE_ARRAY
                            && primitive.kind() != PrimitiveKind.FIXED_LEN_BYTE_ARRAY)) {
                throw new IllegalArgumentException(
                        "spatial-coverings geometry column '" + geometry.dot() + "' is not a binary geometry leaf");
            }
            Set<ColumnPath> paths = new LinkedHashSet<>(
                    List.of(configured.xmin(), configured.xmax(), configured.ymin(), configured.ymax()));
            if (paths.size() != 4) {
                throw new IllegalArgumentException(
                        "spatial-coverings for '" + geometry.dot() + "' must use four distinct leaf paths");
            }
            paths.forEach(path -> validateLeaf(schema, geometry, path));
            geo.flatMap(metadata -> BboxCoverings.nativeCoveringOf(geometry, schema, metadata))
                    .ifPresent(nativeValue -> {
                        if (!nativeValue.equals(configured)) {
                            throw new IllegalArgumentException("spatial-coverings for '" + geometry.dot()
                                    + "' conflicts with the covering declared by GeoParquet metadata");
                        }
                    });
        }
    }

    private static void validateLeaf(ParquetSchema schema, ColumnPath geometry, ColumnPath path) {
        SchemaNode node = schema.find(path)
                .orElseThrow(() -> new IllegalArgumentException("spatial-coverings leaf '" + path.dot()
                        + "' for geometry '" + geometry.dot() + "' does not exist"));
        if (!(node instanceof SchemaNode.Primitive primitive)
                || (primitive.kind() != PrimitiveKind.FLOAT && primitive.kind() != PrimitiveKind.DOUBLE)) {
            throw new IllegalArgumentException(
                    "spatial-coverings leaf '" + path.dot() + "' must be a FLOAT or DOUBLE scalar column");
        }
        if (schema.maxLevels(path).maxRepetitionLevel() != 0) {
            throw new IllegalArgumentException("spatial-coverings leaf '" + path.dot() + "' must not be repeated");
        }
    }
}
