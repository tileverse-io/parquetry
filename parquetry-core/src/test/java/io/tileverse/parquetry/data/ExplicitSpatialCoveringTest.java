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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.explain.RowGroupOutcome;
import io.tileverse.parquetry.internal.write.WriteFixtures;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.runtime.ParquetRuntime;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.geoparquet.BboxCovering;
import io.tileverse.parquetry.schema.geo.geoparquet.SpatialCoveringOverrides;
import io.tileverse.parquetry.testsupport.Wkb;

class ExplicitSpatialCoveringTest {
    private static final ColumnPath GEOMETRY = ColumnPath.of("geometry");
    private static final BboxCovering COVERING = BboxCovering.conventional();

    @Test
    void configuredCoveringParticipatesInSpatialPruning(@TempDir Path dir) throws Exception {
        Path file = WriteFixtures.writeRows(
                dir.resolve("explicit-covering.parquet"),
                schema(),
                WriteOptions.builder()
                        .tempDir(dir)
                        .geoParquetMetadata(WriteOptions.GeoParquetMetadataMode.V1_1_ONLY)
                        .bboxCovering(WriteOptions.CoveringMode.NONE)
                        .crsEpsg("geometry", 4326)
                        .build(),
                List.of(row()));
        var predicate = Pred.col(GEOMETRY).bboxIntersects(Bbox.of2d(0, 0, 1, 1));

        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader reader = ParquetFileReader.open(
                    source,
                    ParquetRuntime.defaultRuntime(),
                    Optional.empty(),
                    new SpatialCoveringOverrides(Map.of(GEOMETRY, COVERING)));

            assertThat(reader.explain(predicate, Projection.ALL, ReadOptions.DEFAULTS)
                            .rowGroups()
                            .getFirst()
                            .outcome())
                    .isEqualTo(RowGroupOutcome.ELIMINATED);
        }
    }

    @Test
    void configuredCoveringRemainsAConservativePrefilter(@TempDir Path dir) throws Exception {
        Path file = WriteFixtures.writeRows(
                dir.resolve("covering-false-positive.parquet"),
                schema(),
                WriteOptions.builder()
                        .tempDir(dir)
                        .geoParquetMetadata(WriteOptions.GeoParquetMetadataMode.V1_1_ONLY)
                        .bboxCovering(WriteOptions.CoveringMode.NONE)
                        .crsEpsg("geometry", 4326)
                        .build(),
                List.of(row(0d, 20d)));
        var predicate = Pred.col(GEOMETRY).bboxIntersects(Bbox.of2d(0, 0, 1, 1));

        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            ParquetFileReader reader = ParquetFileReader.open(
                    source,
                    ParquetRuntime.defaultRuntime(),
                    Optional.empty(),
                    new SpatialCoveringOverrides(Map.of(GEOMETRY, COVERING)));
            try (Stream<ParquetRecord> rows = reader.read(predicate, Projection.ALL, ReadOptions.DEFAULTS)) {
                assertThat(rows).isEmpty();
            }
        }
    }

    private static Map<ColumnPath, Object> row() {
        return row(10d, 10d);
    }

    private static Map<ColumnPath, Object> row(double min, double max) {
        return Map.of(
                GEOMETRY,
                Wkb.fromWkt("POINT (10 10)"),
                COVERING.xmin(),
                min,
                COVERING.ymin(),
                min,
                COVERING.xmax(),
                max,
                COVERING.ymax(),
                max);
    }

    private static ParquetSchema schema() {
        SchemaNode.Group bbox = new SchemaNode.Group(
                "bbox",
                Repetition.REQUIRED,
                List.of(dbl("xmin"), dbl("ymin"), dbl("xmax"), dbl("ymax")),
                Optional.empty(),
                -1);
        SchemaNode.Primitive geometry = new SchemaNode.Primitive(
                "geometry", Repetition.REQUIRED, PrimitiveKind.BYTE_ARRAY, OptionalInt.empty(), Optional.empty(), -1);
        return new ParquetSchema(
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(geometry, bbox), Optional.empty(), -1));
    }

    private static SchemaNode.Primitive dbl(String name) {
        return new SchemaNode.Primitive(
                name, Repetition.REQUIRED, PrimitiveKind.DOUBLE, OptionalInt.empty(), Optional.empty(), -1);
    }
}
