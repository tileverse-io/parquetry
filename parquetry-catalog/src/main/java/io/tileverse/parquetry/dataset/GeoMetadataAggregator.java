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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;

import io.tileverse.parquetry.format.BoundingBox;
import io.tileverse.parquetry.format.EdgeInterpolationAlgorithm;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.ParquetCrs;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoColumn;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;
import io.tileverse.parquetry.schema.geo.projjson.CoordinateReferenceSystem;
import io.tileverse.parquetry.schema.geo.projjson.Identifier;

/**
 * Unions the per-file GeoParquet metadata of one dataset's files into a single aggregated view. The input holds one
 * entry per file of the dataset, with its location, its schema and its geo metadata.
 *
 * <p>The column SET is the union of the columns declared by the files, in first-seen order. For each column,
 * {@code edges}, {@code orientation}, {@code epoch}, and {@code covering} are taken from the first file that declares
 * that column. Only {@code bbox} and {@code geometry_types} are unioned across files. The aggregated bbox is 2D: Z and
 * M extents are intentionally dropped on union.
 *
 * <p>The files must agree on the primary column, and on the CRS, the encoding and the edges of each geometry column. A
 * dataset whose files disagree is malformed: merging files in different CRSes would mix their coordinates. A
 * disagreement fails with a {@link ParquetSchemaException} naming the column, the two values and one file of each.
 *
 * <p>The CRS and the edges come from the Geometry or Geography annotation of the column in the schema of each file. The
 * reader derives that annotation from the geo metadata when the file has no native one. Two CRSes agree when their
 * annotations are equal: an absent CRS and an explicit OGC:CRS84 disagree, as two definitions with one identifier do.
 * The files declaring the column in their geo metadata must also agree on the CRS given there, because a native
 * annotation without a CRS hides it. The primary column and the encoding come from the geo metadata. A file without geo
 * metadata, or without the column in it, takes no part in the agreement on the primary column, the encoding and the CRS
 * of the geo metadata.
 *
 * <p>A column's aggregated bbox is known only when each file holding the column declares one. A file without geo
 * metadata, or without a bbox for the column, could hold geometries anywhere, and leaves the aggregated bbox empty. A
 * file without the column holds none of its geometries and adds nothing.
 *
 * <p>The geometry types of a column follow the same rule. GeoParquet reads an empty {@code geometry_types} list as
 * unknown. When a file holding the column has no geo metadata, no entry for the column, or an empty list, the file may
 * hold any type, and the aggregated list is empty.
 *
 * <p>The aggregate preserves the input's GeoParquet spec version subtype (a {@code V2} input yields a {@code V2}
 * aggregate), rather than forcing every result into one version.
 */
public final class GeoMetadataAggregator {

    private GeoMetadataAggregator() {}

    /**
     * The GeoParquet metadata of one file of a dataset.
     *
     * @param location the location of the file, used in error messages
     * @param schema the schema of the file, with the Geometry or Geography annotations derived from its geo metadata
     * @param geo the geo metadata of the file, empty when it has none or none readable
     */
    public record FileGeoMetadata(String location, ParquetSchema schema, Optional<GeoParquetMetadata> geo) {

        public FileGeoMetadata {
            Objects.requireNonNull(location, "location");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(geo, "geo");
        }

        private Optional<GeoColumn> geoColumn(String columnName) {
            return geo.map(metadata -> metadata.columns().get(columnName));
        }

        private boolean hasColumn(String columnName) {
            for (SchemaNode column : schema.root().children()) {
                if (column.name().equals(columnName)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** One value of a geo property and the file holding it, for a disagreement message. */
    private record Sighting(String value, String location) {}

    /** The CRS and the edge model of a geometry column in one file, read from the annotation of the column. */
    private record ColumnAnnotation(Optional<ParquetCrs> crs, String edges, String location) {}

    /** The CRS of a geometry column in one file, in the form of an annotation, for a comparison. */
    private record CrsSighting(Optional<ParquetCrs> crs, String location) {}

    /**
     * The aggregated geo metadata of {@code files}, empty when none of them has geo metadata.
     *
     * @throws ParquetSchemaException when two files disagree on the primary column, or on the CRS, the encoding or the
     *     edges of a geometry column
     */
    public static Optional<GeoParquetMetadata> aggregate(List<FileGeoMetadata> files) {
        requireOneCrsAndEdgeModelPerColumn(files);
        List<FileGeoMetadata> declaring = declaringFiles(files);
        if (declaring.isEmpty()) {
            return Optional.empty();
        }
        String primary = requireConsistentPrimaryColumn(declaring);
        Map<String, GeoColumn> mergedColumns = new LinkedHashMap<>();
        for (String columnName : columnNamesAcrossFiles(declaring)) {
            mergedColumns.put(columnName, mergeColumn(columnName, files));
        }
        GeoParquetMetadata first = declaring.get(0).geo().orElseThrow();
        return Optional.of(rebuildPreservingVersion(first, primary, mergedColumns));
    }

    /**
     * Rejects a geometry column with two CRSes, or with planar edges in one file and spherical edges in another. The
     * schemas of the files are compared without their geometry annotations, and this check keeps such files apart.
     */
    private static void requireOneCrsAndEdgeModelPerColumn(List<FileGeoMetadata> files) {
        Map<String, ColumnAnnotation> firstByColumn = new HashMap<>();
        for (FileGeoMetadata file : files) {
            for (SchemaNode column : file.schema().root().children()) {
                Optional<ColumnAnnotation> annotation = geometryAnnotation(column, file.location());
                if (annotation.isPresent()) {
                    ColumnAnnotation sighting = annotation.orElseThrow();
                    ColumnAnnotation first = firstByColumn.computeIfAbsent(column.name(), unused -> sighting);
                    requireSameCrs(column.name(), crsOf(first), crsOf(sighting));
                    requireSameValue(column.name(), "edges", edgesOf(first), edgesOf(sighting));
                }
            }
        }
    }

    private static Optional<ColumnAnnotation> geometryAnnotation(SchemaNode column, String location) {
        if (column instanceof SchemaNode.Primitive primitive) {
            return primitive.logicalType().flatMap(type -> geometryAnnotation(type, location));
        }
        return Optional.empty();
    }

    private static Optional<ColumnAnnotation> geometryAnnotation(LogicalType type, String location) {
        return switch (type) {
            case LogicalType.Geometry(Optional<ParquetCrs> crs) ->
                Optional.of(new ColumnAnnotation(crs, "planar", location));
            case LogicalType.Geography(Optional<ParquetCrs> crs, Optional<EdgeInterpolationAlgorithm> algorithm) ->
                Optional.of(new ColumnAnnotation(crs, sphericalEdges(algorithm), location));
            default -> Optional.empty();
        };
    }

    private static String sphericalEdges(Optional<EdgeInterpolationAlgorithm> algorithm) {
        return algorithm.map(GeoMetadataAggregator::lowerCase).orElse("spherical");
    }

    private static String lowerCase(EdgeInterpolationAlgorithm algorithm) {
        return algorithm.name().toLowerCase(Locale.ROOT);
    }

    /**
     * Rejects two CRS annotations that are not equal. Two definitions with the same identifier or name print alike, and
     * the message then says that the definitions differ.
     */
    private static void requireSameCrs(String columnName, CrsSighting first, CrsSighting other) {
        if (first.crs().equals(other.crs())) {
            return;
        }
        Sighting firstCrs = new Sighting(describe(first.crs()), first.location());
        Sighting otherCrs = new Sighting(describe(other.crs()), other.location());
        String message = disagreementMessage(columnName, "crs", firstCrs, otherCrs);
        if (firstCrs.value().equals(otherCrs.value())) {
            message = message + "; the two definitions of the crs differ";
        }
        throw new ParquetSchemaException(message);
    }

    private static CrsSighting crsOf(ColumnAnnotation annotation) {
        return new CrsSighting(annotation.crs(), annotation.location());
    }

    private static Sighting edgesOf(ColumnAnnotation annotation) {
        return new Sighting(annotation.edges(), annotation.location());
    }

    /**
     * The CRS of a column for a message: {@code absent} without a CRS, else its identifier, such as {@code EPSG:4326},
     * or the name of its PROJJSON definition.
     */
    private static String describe(Optional<ParquetCrs> crs) {
        if (crs.isEmpty()) {
            return "absent";
        }
        return switch (crs.orElseThrow()) {
            case ParquetCrs.Inline(CoordinateReferenceSystem definition) -> describe(definition);
            case ParquetCrs.AuthorityCode(String authority, String code) -> authority + ":" + code;
            case ParquetCrs.Srid(long id) -> "srid:" + id;
            case ParquetCrs.ProjjsonKey(String key) -> "projjson:" + key;
        };
    }

    private static String describe(CoordinateReferenceSystem definition) {
        Optional<Identifier> id = definition.id();
        if (id.isPresent()) {
            return id.orElseThrow().authority() + ":" + id.orElseThrow().code();
        }
        return definition.name().orElse("unnamed PROJJSON");
    }

    private static List<FileGeoMetadata> declaringFiles(List<FileGeoMetadata> files) {
        List<FileGeoMetadata> declaring = new ArrayList<>(files.size());
        for (FileGeoMetadata file : files) {
            if (file.geo().isPresent()) {
                declaring.add(file);
            }
        }
        return declaring;
    }

    private static String requireConsistentPrimaryColumn(List<FileGeoMetadata> declaring) {
        Sighting first = primaryColumn(declaring.get(0));
        for (FileGeoMetadata file : declaring) {
            Sighting sighting = primaryColumn(file);
            if (!sighting.value().equals(first.value())) {
                throw new ParquetSchemaException(
                        "geo metadata has primary column '%s' in '%s' and primary column '%s' in '%s'"
                                .formatted(first.value(), first.location(), sighting.value(), sighting.location()));
            }
        }
        return first.value();
    }

    private static Sighting primaryColumn(FileGeoMetadata file) {
        return new Sighting(file.geo().orElseThrow().primaryColumn(), file.location());
    }

    private static Set<String> columnNamesAcrossFiles(List<FileGeoMetadata> declaring) {
        Set<String> names = new LinkedHashSet<>();
        for (FileGeoMetadata file : declaring) {
            names.addAll(file.geo().orElseThrow().columns().keySet());
        }
        return names;
    }

    private static GeoColumn mergeColumn(String columnName, List<FileGeoMetadata> files) {
        FileGeoMetadata templateFile = firstFileDeclaring(columnName, files);
        GeoColumn template = templateFile.geoColumn(columnName).orElseThrow();
        for (FileGeoMetadata file : files) {
            if (file.geoColumn(columnName).isPresent()) {
                requireConsistentCrsAndEncoding(columnName, templateFile, file);
            }
        }
        return GeoColumn.builder()
                .encoding(template.encoding())
                .geometryTypes(typesOfFilesWithColumn(columnName, files))
                .crs(template.crs())
                .edges(template.edges())
                .orientation(template.orientation())
                .bbox(bboxOfFilesWithColumn(columnName, files))
                .epoch(template.epoch())
                .covering(template.covering())
                .build();
    }

    private static FileGeoMetadata firstFileDeclaring(String columnName, List<FileGeoMetadata> files) {
        for (FileGeoMetadata file : files) {
            if (file.geoColumn(columnName).isPresent()) {
                return file;
            }
        }
        throw new IllegalStateException("no file contains geo column '" + columnName + "'");
    }

    /**
     * Rejects two files whose geo metadata gives a column two CRSes or two encodings. The CRS of the geo metadata is
     * compared besides the annotation: a native annotation without a CRS hides it, and readers such as GeoTools then
     * take the CRS from the geo metadata.
     */
    private static void requireConsistentCrsAndEncoding(
            String columnName, FileGeoMetadata templateFile, FileGeoMetadata file) {
        GeoColumn template = templateFile.geoColumn(columnName).orElseThrow();
        GeoColumn column = file.geoColumn(columnName).orElseThrow();
        CrsSighting firstCrs = new CrsSighting(template.crs().nativeCrs(), templateFile.location());
        CrsSighting otherCrs = new CrsSighting(column.crs().nativeCrs(), file.location());
        requireSameCrs(columnName, firstCrs, otherCrs);
        Sighting first = new Sighting(describeEncoding(template), templateFile.location());
        Sighting other = new Sighting(describeEncoding(column), file.location());
        requireSameValue(columnName, "encoding", first, other);
    }

    private static void requireSameValue(String columnName, String property, Sighting first, Sighting other) {
        if (!first.value().equals(other.value())) {
            throw new ParquetSchemaException(disagreementMessage(columnName, property, first, other));
        }
    }

    private static String disagreementMessage(String columnName, String property, Sighting first, Sighting other) {
        return "geo column '%s' has %s %s in '%s' and %s %s in '%s'"
                .formatted(
                        columnName,
                        property,
                        first.value(),
                        first.location(),
                        property,
                        other.value(),
                        other.location());
    }

    private static String describeEncoding(GeoColumn column) {
        return column.encoding().orElse("absent");
    }

    /**
     * The union of the geometry types declared for {@code columnName} by the files holding the column, in first-seen
     * order. Empty, meaning unknown, as soon as one of these files declares none.
     */
    private static List<String> typesOfFilesWithColumn(String columnName, List<FileGeoMetadata> files) {
        Set<String> union = new LinkedHashSet<>();
        for (FileGeoMetadata file : files) {
            if (!file.hasColumn(columnName)) {
                continue;
            }
            List<String> declared = declaredTypes(file, columnName);
            if (declared.isEmpty()) {
                return List.of();
            }
            union.addAll(declared);
        }
        return List.copyOf(union);
    }

    private static List<String> declaredTypes(FileGeoMetadata file, String columnName) {
        return file.geoColumn(columnName).map(GeoColumn::geometryTypes).orElse(List.of());
    }

    /**
     * The union of the bboxes declared for {@code columnName} by the files holding the column. Empty as soon as one of
     * these files declares none, or one proving nothing about its geometries ({@link BoundingBox#provesNothing()}). A
     * declared bbox without an extent ({@link BoundingBox#hasExtent()}) adds nothing to the union.
     */
    private static Optional<BoundingBox> bboxOfFilesWithColumn(String columnName, List<FileGeoMetadata> files) {
        Optional<BoundingBox> union = Optional.empty();
        for (FileGeoMetadata file : files) {
            if (!file.hasColumn(columnName)) {
                continue;
            }
            Optional<BoundingBox> declared = declaredBbox(file, columnName).filter(bbox -> !bbox.provesNothing());
            if (declared.isEmpty()) {
                return Optional.empty();
            }
            union = unionBbox(union, declared.filter(BoundingBox::hasExtent));
        }
        return union;
    }

    private static Optional<BoundingBox> declaredBbox(FileGeoMetadata file, String columnName) {
        return file.geoColumn(columnName).flatMap(GeoColumn::bbox);
    }

    private static GeoParquetMetadata rebuildPreservingVersion(
            GeoParquetMetadata first, String primary, Map<String, GeoColumn> mergedColumns) {
        return switch (first) {
            case GeoParquetMetadata.V1_0 v -> new GeoParquetMetadata.V1_0(v.version(), primary, mergedColumns);
            case GeoParquetMetadata.V1_1 v -> new GeoParquetMetadata.V1_1(v.version(), primary, mergedColumns);
            case GeoParquetMetadata.V2 v -> new GeoParquetMetadata.V2(v.version(), primary, mergedColumns);
        };
    }

    private static Optional<BoundingBox> unionBbox(Optional<BoundingBox> acc, Optional<BoundingBox> next) {
        if (next.isEmpty()) {
            return acc;
        }
        if (acc.isEmpty()) {
            return next;
        }
        BoundingBox a = acc.get();
        BoundingBox b = next.get();
        if (a.wrapsAntimeridian() || b.wrapsAntimeridian()) {
            return Optional.of(fullLongitudeSuperset(a, b));
        }
        return Optional.of(new BoundingBox(
                Math.min(a.xmin(), b.xmin()),
                Math.max(a.xmax(), b.xmax()),
                Math.min(a.ymin(), b.ymin()),
                Math.max(a.ymax(), b.ymax()),
                OptionalDouble.empty(),
                OptionalDouble.empty(),
                OptionalDouble.empty(),
                OptionalDouble.empty()));
    }

    /**
     * A box spanning the whole longitude range with the unioned latitude extent. An antimeridian-wrapping box cannot be
     * unioned coordinate-wise; rather than drop either box (which would under-report bounds), widen longitude to the
     * full geographic range. Antimeridian wrapping is meaningful only for geographic longitude in degrees, where the
     * full range is {@code [-180, 180]}.
     */
    private static BoundingBox fullLongitudeSuperset(BoundingBox a, BoundingBox b) {
        return new BoundingBox(
                -180,
                180,
                Math.min(a.ymin(), b.ymin()),
                Math.max(a.ymax(), b.ymax()),
                OptionalDouble.empty(),
                OptionalDouble.empty(),
                OptionalDouble.empty(),
                OptionalDouble.empty());
    }
}
