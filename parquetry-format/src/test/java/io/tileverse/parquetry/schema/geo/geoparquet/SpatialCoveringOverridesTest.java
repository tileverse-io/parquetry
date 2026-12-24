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

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;

import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

class SpatialCoveringOverridesTest {

    private static final ColumnPath GEOMETRY = ColumnPath.of("geometry");
    private static final ColumnPath OTHER = ColumnPath.of("other");
    private static final BboxCovering BBOX = covering("bbox");
    private static final BboxCovering OTHER_BBOX = covering("other_bbox");

    @Test
    void multipleGeometryColumnsKeepDistinctExplicitAssociations() {
        SpatialCoveringOverrides overrides = new SpatialCoveringOverrides(Map.of(GEOMETRY, BBOX, OTHER, OTHER_BBOX));

        assertThatNoException().isThrownBy(() -> overrides.validate(schema(), Optional.empty()));
    }

    @Test
    void absentGeoMetadataStillAllowsAnExplicitAssociation() {
        SpatialCoveringOverrides overrides = new SpatialCoveringOverrides(Map.of(GEOMETRY, BBOX));

        assertThatNoException().isThrownBy(() -> overrides.validate(schema(), Optional.empty()));
    }

    @Test
    void invalidConfiguredLeafPathIsRejected() {
        BboxCovering invalid = new BboxCovering(
                ColumnPath.of("missing"), BBOX.xmax(), BBOX.ymin(), BBOX.ymax(), Optional.empty(), Optional.empty());
        SpatialCoveringOverrides overrides = new SpatialCoveringOverrides(Map.of(GEOMETRY, invalid));

        assertThatThrownBy(() -> overrides.validate(schema(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing")
                .hasMessageContaining("does not exist");
    }

    @Test
    void conflictingNativeDeclarationIsRejected() {
        SpatialCoveringOverrides overrides = new SpatialCoveringOverrides(Map.of(GEOMETRY, OTHER_BBOX));
        GeoParquetMetadata geo = GeoParquetMetadata.parse("""
                {"version":"1.1.0","primary_column":"geometry","columns":{"geometry":{"encoding":"WKB",\
                "geometry_types":[],"covering":{"bbox":{"xmin":["bbox","xmin"],\
                "ymin":["bbox","ymin"],"xmax":["bbox","xmax"],"ymax":["bbox","ymax"]}}},\
                "other":{"encoding":"WKB","geometry_types":[]}}}
                """);

        assertThatThrownBy(() -> overrides.validate(schema(), Optional.of(geo)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("conflicts with the covering declared by GeoParquet metadata");
    }

    private static BboxCovering covering(String struct) {
        return new BboxCovering(
                ColumnPath.of(struct, "xmin"),
                ColumnPath.of(struct, "xmax"),
                ColumnPath.of(struct, "ymin"),
                ColumnPath.of(struct, "ymax"),
                Optional.empty(),
                Optional.empty());
    }

    private static ParquetSchema schema() {
        List<SchemaNode> fields = List.of(geometry("geometry"), geometry("other"), box("bbox"), box("other_bbox"));
        return new ParquetSchema(new SchemaNode.Group("schema", Repetition.REQUIRED, fields, Optional.empty(), -1));
    }

    private static SchemaNode.Primitive geometry(String name) {
        return new SchemaNode.Primitive(
                name,
                Repetition.OPTIONAL,
                PrimitiveKind.BYTE_ARRAY,
                OptionalInt.empty(),
                Optional.of(new LogicalType.Geometry(Optional.empty())),
                -1);
    }

    private static SchemaNode.Group box(String name) {
        List<SchemaNode> leaves =
                List.of(doubleLeaf("xmin"), doubleLeaf("ymin"), doubleLeaf("xmax"), doubleLeaf("ymax"));
        return new SchemaNode.Group(name, Repetition.OPTIONAL, leaves, Optional.empty(), -1);
    }

    private static SchemaNode.Primitive doubleLeaf(String name) {
        return new SchemaNode.Primitive(
                name, Repetition.OPTIONAL, PrimitiveKind.DOUBLE, OptionalInt.empty(), Optional.empty(), -1);
    }
}
