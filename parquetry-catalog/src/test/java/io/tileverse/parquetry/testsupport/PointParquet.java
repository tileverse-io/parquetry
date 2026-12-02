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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import io.tileverse.parquetry.columnar.BinaryVector;
import io.tileverse.parquetry.columnar.ColumnVector;
import io.tileverse.parquetry.columnar.DefaultParquetRecordBatch;
import io.tileverse.parquetry.columnar.ParquetRecordBatch;
import io.tileverse.parquetry.columnar.Validity;
import io.tileverse.parquetry.data.ParquetFileWriter;
import io.tileverse.parquetry.data.WriteOptions;
import io.tileverse.parquetry.data.WriteOptions.GeoParquetMetadataMode;
import io.tileverse.parquetry.data.WriteOptions.RowGroupSize;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;

/**
 * Writes single-column Parquet files holding 2D {@code POINT(x y)} geometries through the parquetry columnar writer,
 * the shared fixture for catalog tests that exercise file-level spatial pruning. Each writer method selects which
 * GeoParquet metadata lands in the file: the 1.1 geo document, the native 2.0 annotation with statistics, both, or the
 * native annotation alone with no geo document.
 */
public final class PointParquet {

    private PointParquet() {}

    /**
     * Writes {@code points} as a flat, single geometry-column GeoParquet file at {@code file}. Each point becomes a
     * little-endian WKB {@code POINT(x y)}. The {@code mode} selects which GeoParquet metadata encoding the file gets,
     * which in turn decides whether file-level bounds come from the 1.1 JSON bbox or the 2.0 native statistics.
     *
     * @return {@code file}, for caller convenience
     */
    public static Path writePoints(Path file, String column, GeoParquetMetadataMode mode, double[][] points)
            throws Exception {
        ParquetSchema schema = flatGeometrySchema(column);
        WriteOptions options = WriteOptions.builder()
                .tempDir(file.getParent())
                .geoParquetMetadata(mode)
                .crsEpsg(column, 4326)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(file), schema, options)) {
            writer.writeBatch(pointBatch(schema, column, points));
        }
        return file;
    }

    /**
     * Writes the same flat, single geometry-column GeoParquet file as {@link #writePoints}, with one row group per
     * entry of {@code rowGroups} holding that entry's points.
     *
     * @return {@code file}, for caller convenience
     */
    public static Path writePointRowGroups(
            Path file, String column, GeoParquetMetadataMode mode, double[][]... rowGroups) throws Exception {
        ParquetSchema schema = flatGeometrySchema(column);
        WriteOptions options = WriteOptions.builder()
                .tempDir(file.getParent())
                .geoParquetMetadata(mode)
                .crsEpsg(column, 4326)
                .rowGroupSize(RowGroupSize.rows(1))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(file), schema, options)) {
            for (double[][] points : rowGroups) {
                writer.writeBatch(pointBatch(schema, column, points));
            }
        }
        return file;
    }

    /**
     * Writes {@code points} as a flat, single geometry-column Parquet file at {@code file} whose leaf is annotated with
     * the native {@code GEOMETRY} logical type: the file records geospatial statistics for that leaf and holds no
     * {@code "geo"} key-value document. This is the shape produced by a Parquet-native geometry writer without
     * GeoParquet metadata: the leaf is annotated up front and no CRS is configured. Without a configured CRS the writer
     * has no geometry column to describe in a geo document.
     *
     * @return {@code file}, for caller convenience
     */
    public static Path writePointsWithoutGeoMetadata(Path file, String column, double[][] points) throws Exception {
        return writePointsWithoutGeoMetadata(file, column, Optional.empty(), points);
    }

    /**
     * Writes the same file as {@link #writePointsWithoutGeoMetadata(Path, String, double[][])}, with {@code crs} in the
     * native {@code GEOMETRY} annotation of the leaf. The annotation is then the only place holding the CRS.
     *
     * @return {@code file}, for caller convenience
     */
    public static Path writePointsWithoutGeoMetadata(
            Path file, String column, Optional<ParquetCrs> crs, double[][] points) throws Exception {
        ColumnPath geometry = ColumnPath.of(column);
        ParquetSchema schema =
                flatGeometrySchema(column).withLogicalTypes(Map.of(geometry, new LogicalType.Geometry(crs)));
        WriteOptions options = WriteOptions.builder().tempDir(file.getParent()).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(file), schema, options)) {
            writer.writeBatch(pointBatch(schema, column, points));
        }
        return file;
    }

    private static ParquetRecordBatch pointBatch(ParquetSchema schema, String column, double[][] points) {
        MemorySegment[] wkb = new MemorySegment[points.length];
        for (int i = 0; i < points.length; i++) {
            wkb[i] = MemorySegment.ofArray(wkbPoint(points[i][0], points[i][1]));
        }
        BitSet allValid = new BitSet(points.length);
        allValid.set(0, points.length);
        Validity validity = Validity.of(allValid, points.length);
        Map<ColumnPath, ColumnVector> columns = Map.of(ColumnPath.of(column), BinaryVector.materialized(wkb, validity));
        return new DefaultParquetRecordBatch(schema, columns, points.length);
    }

    private static ParquetSchema flatGeometrySchema(String column) {
        SchemaNode.Primitive leaf = new SchemaNode.Primitive(
                column, Repetition.REQUIRED, PrimitiveKind.BYTE_ARRAY, OptionalInt.empty(), Optional.empty(), -1);
        SchemaNode.Group root =
                new SchemaNode.Group("schema", Repetition.REQUIRED, List.of(leaf), Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    private static byte[] wkbPoint(double x, double y) {
        ByteBuffer buffer = ByteBuffer.allocate(21).order(ByteOrder.LITTLE_ENDIAN);
        buffer.put((byte) 1);
        buffer.putInt(1);
        buffer.putDouble(x);
        buffer.putDouble(y);
        return buffer.array();
    }
}
