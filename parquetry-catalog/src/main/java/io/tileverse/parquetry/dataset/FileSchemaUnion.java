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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.GroupKind;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

/**
 * The union of the columns of the files of a dataset. Columns match by exact name, at the top level only. The union
 * lists the columns of the first file, then each new column where it first appears.
 *
 * <p>Two columns with one name need the same type: the same physical kind, type length and logical type, and for a
 * group the same children by name and position. Field ids do not count. A geometry or geography annotation does not
 * count either, because the reader derives it from the {@code geo} metadata of each file. A signed integer annotation
 * on INT32 or INT64 does not count, at any depth, because some writers add it and others do not. Required and optional
 * do not count at the top level, and must agree below it. Plain numbers widen at the top level: INT32 with INT64 gives
 * INT64, and FLOAT with DOUBLE gives DOUBLE.
 *
 * <p>A {@link FileShape} tells how each column of the union is presented for one file. Files with equal schemas share
 * one shape.
 */
public final class FileSchemaUnion {

    private final ParquetSchema schema;
    private final boolean uniform;
    private final List<FileShape> shapeByFile;
    private final Map<ColumnPath, String> columnsMissingInSomeFiles;

    private FileSchemaUnion(
            ParquetSchema schema,
            boolean uniform,
            List<FileShape> shapeByFile,
            Map<ColumnPath, String> columnsMissingInSomeFiles) {
        this.schema = schema;
        this.uniform = uniform;
        this.shapeByFile = shapeByFile;
        this.columnsMissingInSomeFiles = columnsMissingInSomeFiles;
    }

    /**
     * The union of {@code fileSchemas}.
     *
     * @param fileSchemas the schemas of the files, in listing order
     * @param locations the locations of the files, in the same order, used in error messages
     * @throws ParquetSchemaException when two files give one column different types
     */
    public static FileSchemaUnion of(List<ParquetSchema> fileSchemas, List<String> locations) {
        requireOneLocationPerSchema(fileSchemas, locations);
        DistinctSchemas distinct = DistinctSchemas.of(fileSchemas, locations);
        if (distinct.schemas().size() == 1) {
            return uniformUnion(fileSchemas.get(0), fileSchemas.size());
        }
        List<UnionColumn> columns = unionColumns(distinct.schemas());
        ParquetSchema union = unionSchema(fileSchemas.get(0), columns);
        List<FileShape> distinctShapes = shapesOf(distinct.schemas(), columns, union);
        List<FileShape> shapeByFile = distinct.perFile(distinctShapes);
        return new FileSchemaUnion(union, false, shapeByFile, missingColumns(columns));
    }

    /** The schema of the dataset: the union of the top-level columns of its files. */
    public ParquetSchema schema() {
        return schema;
    }

    /** Whether the files have equal schemas. The union of such files is the schema of any of them. */
    public boolean uniform() {
        return uniform;
    }

    /** How the columns of the union are presented for the file at {@code fileIndex} in listing order. */
    public FileShape shapeOf(int fileIndex) {
        return shapeByFile.get(fileIndex);
    }

    /**
     * The top-level columns missing from some files, in union order, each with the location of the first file lacking
     * it.
     */
    public Map<ColumnPath, String> columnsMissingInSomeFiles() {
        return columnsMissingInSomeFiles;
    }

    /**
     * How the columns of the union are presented for the files of one schema.
     *
     * @param fileSchema the schema of these files
     * @param columns one entry per column of the union, in the order of the union
     * @param inUnionOrder whether these files hold their columns in the order of the union
     * @param missingPaths the paths of the columns missing from these files in the union schema: the path of each
     *     missing top-level column and the paths of the leaves below it
     */
    public record FileShape(
            ParquetSchema fileSchema, List<ColumnShape> columns, boolean inUnionOrder, Set<ColumnPath> missingPaths) {

        public FileShape {
            Objects.requireNonNull(fileSchema, "fileSchema");
            columns = List.copyOf(columns);
            missingPaths = Set.copyOf(missingPaths);
        }
    }

    /** How one column of the union is presented for a file. */
    public sealed interface ColumnShape {

        /** The name of the column in the union. */
        String name();

        /** The file has the column with the type of the union. */
        record Present(String name) implements ColumnShape {}

        /** The file has the column as a narrower number, promoted to {@code target} on read. */
        record Widened(String name, PrimitiveKind target) implements ColumnShape {}

        /** The file lacks the column. It reads as null, with {@code type} as the node of the union. */
        record Missing(String name, SchemaNode type) implements ColumnShape {}
    }

    /** The type of a column for a message: {@code INT32}, {@code INT32 (DATE)}, a group as {@code struct}. */
    static String describeType(SchemaNode column) {
        return ColumnTypes.describe(column);
    }

    /**
     * Whether a column is a plain signed integer: INT32 without annotation or with a signed 8, 16 or 32-bit annotation,
     * or INT64 without annotation or with a signed 64-bit annotation. Its annotation does not count in a comparison of
     * types.
     */
    static boolean isPlainSignedInteger(SchemaNode column) {
        return ColumnTypes.isPlainSignedInteger(column);
    }

    private static void requireOneLocationPerSchema(List<ParquetSchema> fileSchemas, List<String> locations) {
        if (fileSchemas.isEmpty()) {
            throw new IllegalArgumentException("A union of file schemas needs at least one file");
        }
        if (fileSchemas.size() != locations.size()) {
            throw new IllegalArgumentException("Got " + fileSchemas.size() + " file schemas and " + locations.size()
                    + " locations; each file needs one location");
        }
    }

    private static FileSchemaUnion uniformUnion(ParquetSchema schema, int fileCount) {
        List<ColumnShape> columns = new ArrayList<>();
        for (SchemaNode column : schema.root().children()) {
            columns.add(new ColumnShape.Present(column.name()));
        }
        FileShape shape = new FileShape(schema, columns, true, Set.of());
        return new FileSchemaUnion(schema, true, Collections.nCopies(fileCount, shape), Map.of());
    }

    private static List<UnionColumn> unionColumns(List<DistinctSchema> files) {
        Map<String, ColumnMerge> merges = new LinkedHashMap<>();
        for (DistinctSchema file : files) {
            for (SchemaNode node : file.schema().root().children()) {
                ColumnMerge merge = merges.get(node.name());
                if (merge == null) {
                    merges.put(node.name(), new ColumnMerge(node, file.location()));
                } else {
                    merge.add(node, file.location());
                }
            }
        }
        List<UnionColumn> columns = new ArrayList<>(merges.size());
        for (ColumnMerge merge : merges.values()) {
            merge.markFilesLacking(files);
            columns.add(merge.result());
        }
        return columns;
    }

    private static ParquetSchema unionSchema(ParquetSchema firstFile, List<UnionColumn> columns) {
        SchemaNode.Group root = firstFile.root();
        List<SchemaNode> children = new ArrayList<>(columns.size());
        for (UnionColumn column : columns) {
            children.add(column.node());
        }
        SchemaNode.Group unionRoot =
                new SchemaNode.Group(root.name(), root.repetition(), children, root.logicalType(), root.fieldId());
        return new ParquetSchema(unionRoot);
    }

    private static List<FileShape> shapesOf(
            List<DistinctSchema> files, List<UnionColumn> columns, ParquetSchema unionSchema) {
        Map<String, List<ColumnPath>> leavesByColumn = leavesByColumn(unionSchema);
        List<FileShape> shapes = new ArrayList<>(files.size());
        for (DistinctSchema file : files) {
            shapes.add(shapeOf(file, columns, leavesByColumn));
        }
        return shapes;
    }

    private static Map<String, List<ColumnPath>> leavesByColumn(ParquetSchema schema) {
        Map<String, List<ColumnPath>> leavesByColumn = new HashMap<>();
        for (ColumnPath leaf : schema.leafColumns()) {
            leavesByColumn
                    .computeIfAbsent(leaf.part(0), unused -> new ArrayList<>())
                    .add(leaf);
        }
        return leavesByColumn;
    }

    private static FileShape shapeOf(
            DistinctSchema file, List<UnionColumn> columns, Map<String, List<ColumnPath>> leavesByColumn) {
        List<ColumnShape> shapes = new ArrayList<>(columns.size());
        for (UnionColumn column : columns) {
            SchemaNode fileNode = file.columnsByName().get(column.name());
            shapes.add(column.shapeFor(fileNode));
        }
        Set<ColumnPath> missingPaths = missingPaths(shapes, leavesByColumn);
        return new FileShape(file.schema(), shapes, inUnionOrder(file, columns), missingPaths);
    }

    private static Set<ColumnPath> missingPaths(
            List<ColumnShape> shapes, Map<String, List<ColumnPath>> leavesByColumn) {
        Set<ColumnPath> paths = new HashSet<>();
        for (ColumnShape shape : shapes) {
            if (shape instanceof ColumnShape.Missing missing) {
                paths.add(ColumnPath.of(missing.name()));
                paths.addAll(leavesByColumn.getOrDefault(missing.name(), List.of()));
            }
        }
        return paths;
    }

    private static boolean inUnionOrder(DistinctSchema file, List<UnionColumn> columns) {
        List<SchemaNode> fileColumns = file.schema().root().children();
        int position = 0;
        for (UnionColumn column : columns) {
            if (file.columnsByName().containsKey(column.name())) {
                String fileColumn = fileColumns.get(position).name();
                if (!fileColumn.equals(column.name())) {
                    return false;
                }
                position++;
            }
        }
        return true;
    }

    private static Map<ColumnPath, String> missingColumns(List<UnionColumn> columns) {
        Map<ColumnPath, String> missing = new LinkedHashMap<>();
        for (UnionColumn column : columns) {
            column.firstFileLacking().ifPresent(location -> missing.put(ColumnPath.of(column.name()), location));
        }
        return Collections.unmodifiableMap(missing);
    }

    /**
     * The distinct schemas of the files, in order of first appearance, and the index of the schema of each file.
     * Thousands of files usually have a handful of schemas.
     */
    private static final class DistinctSchemas {

        private final List<DistinctSchema> schemas;
        private final int[] schemaIndexByFile;

        private DistinctSchemas(List<DistinctSchema> schemas, int[] schemaIndexByFile) {
            this.schemas = schemas;
            this.schemaIndexByFile = schemaIndexByFile;
        }

        static DistinctSchemas of(List<ParquetSchema> fileSchemas, List<String> locations) {
            Map<ParquetSchema, Integer> indexBySchema = new HashMap<>();
            List<DistinctSchema> schemas = new ArrayList<>();
            int[] schemaIndexByFile = new int[fileSchemas.size()];
            for (int file = 0; file < fileSchemas.size(); file++) {
                ParquetSchema fileSchema = fileSchemas.get(file);
                String location = locations.get(file);
                schemaIndexByFile[file] =
                        indexBySchema.computeIfAbsent(fileSchema, unused -> addDistinct(schemas, fileSchema, location));
            }
            return new DistinctSchemas(schemas, schemaIndexByFile);
        }

        /** Adds the first file of a new schema, and returns the index of that schema. */
        private static int addDistinct(List<DistinctSchema> schemas, ParquetSchema schema, String location) {
            schemas.add(DistinctSchema.of(schema, location));
            return schemas.size() - 1;
        }

        List<DistinctSchema> schemas() {
            return schemas;
        }

        /** The shape of each file, given one shape per distinct schema. Equal schemas share the shape instance. */
        List<FileShape> perFile(List<FileShape> distinctShapes) {
            List<FileShape> shapes = new ArrayList<>(schemaIndexByFile.length);
            for (int schemaIndex : schemaIndexByFile) {
                shapes.add(distinctShapes.get(schemaIndex));
            }
            return List.copyOf(shapes);
        }
    }

    /**
     * One distinct file schema.
     *
     * @param location the location of the first file with this schema
     * @param columnsByName the top-level columns of the schema
     */
    private record DistinctSchema(ParquetSchema schema, String location, Map<String, SchemaNode> columnsByName) {

        static DistinctSchema of(ParquetSchema schema, String location) {
            Map<String, SchemaNode> columnsByName = new HashMap<>();
            for (SchemaNode column : schema.root().children()) {
                columnsByName.put(column.name(), column);
            }
            return new DistinctSchema(schema, location, columnsByName);
        }
    }

    /**
     * A column of the union.
     *
     * @param node the node of the column in the union schema
     * @param firstFileLacking the location of the first file without the column, if any
     */
    private record UnionColumn(String name, SchemaNode node, Optional<String> firstFileLacking) {

        ColumnShape shapeFor(SchemaNode fileNode) {
            if (fileNode == null) {
                return new ColumnShape.Missing(name, node);
            }
            if (node instanceof SchemaNode.Primitive union
                    && fileNode instanceof SchemaNode.Primitive file
                    && union.kind() != file.kind()) {
                return new ColumnShape.Widened(name, union.kind());
            }
            return new ColumnShape.Present(name);
        }
    }

    /** Merges the nodes of one column, file after file, into the node of the union. */
    private static final class ColumnMerge {

        private final String name;
        private SchemaNode node;
        private String nodeLocation;
        private boolean optional;
        private String firstFileLacking;
        private boolean integerAnnotationsAgree = true;

        ColumnMerge(SchemaNode node, String location) {
            this.name = node.name();
            this.node = node;
            this.nodeLocation = location;
            this.optional = node.repetition() == Repetition.OPTIONAL;
        }

        void add(SchemaNode fileNode, String location) {
            optional = optional || fileNode.repetition() == Repetition.OPTIONAL;
            Optional<String> difference = ColumnTypes.firstDifference(node, fileNode);
            if (difference.isEmpty()) {
                noteIntegerAnnotation(fileNode);
                keepFirstGeoAnnotation(fileNode, location);
                return;
            }
            if (ColumnTypes.widens(node, fileNode)) {
                widenTo(fileNode, location);
                return;
            }
            if (ColumnTypes.widens(fileNode, node)) {
                return;
            }
            throw conflict(fileNode, location, difference.get());
        }

        void markFilesLacking(List<DistinctSchema> files) {
            for (DistinctSchema file : files) {
                boolean lacking = !file.columnsByName().containsKey(name);
                if (lacking && firstFileLacking == null) {
                    firstFileLacking = file.location();
                }
                optional = optional || lacking;
            }
        }

        /**
         * The column of the union. It is optional when a file has it optional or lacks it. An integer column keeps its
         * annotation only when the files of the widest kind agree on it.
         */
        UnionColumn result() {
            SchemaNode unionNode = node;
            if (!integerAnnotationsAgree) {
                unionNode = ColumnTypes.withoutAnnotation(unionNode);
            }
            if (optional && unionNode.repetition() == Repetition.REQUIRED) {
                unionNode = ColumnTypes.withRepetition(unionNode, Repetition.OPTIONAL);
            }
            return new UnionColumn(name, unionNode, Optional.ofNullable(firstFileLacking));
        }

        // Writers disagree on annotating plain integers: DuckDB marks them as signed integers, pyarrow and Spark do
        // not.
        private void noteIntegerAnnotation(SchemaNode fileNode) {
            boolean plainInteger = ColumnTypes.isPlainSignedInteger(node);
            if (plainInteger && !node.logicalType().equals(fileNode.logicalType())) {
                integerAnnotationsAgree = false;
            }
        }

        // The files of the narrower kind are widened on read; their annotations do not count for the union node.
        private void widenTo(SchemaNode fileNode, String location) {
            adopt(fileNode, location);
            integerAnnotationsAgree = true;
        }

        // The reader derives the geometry annotation of a file from its geo metadata; the union keeps the first one.
        private void keepFirstGeoAnnotation(SchemaNode fileNode, String location) {
            if (!ColumnTypes.isGeoAnnotated(node) && ColumnTypes.isGeoAnnotated(fileNode)) {
                adopt(fileNode, location);
            }
        }

        private void adopt(SchemaNode fileNode, String location) {
            node = fileNode;
            nodeLocation = location;
        }

        private ParquetSchemaException conflict(SchemaNode fileNode, String location, String difference) {
            String message = "column '%s' is %s in '%s' and %s in '%s'"
                    .formatted(
                            name, ColumnTypes.describe(node), nodeLocation, ColumnTypes.describe(fileNode), location);
            if (ColumnTypes.sameGroupKind(node, fileNode)) {
                message = message + "; they differ at '" + difference + "'";
            }
            return new ParquetSchemaException(message);
        }
    }

    /** The type rules of the union: how two nodes of one column compare, widen and read in a message. */
    private static final class ColumnTypes {

        private ColumnTypes() {}

        /** The path of the first node where two top-level columns differ in type, or empty when they agree. */
        static Optional<String> firstDifference(SchemaNode first, SchemaNode second) {
            return differenceAt(first, second, first.name(), true);
        }

        /** Whether {@code narrow} is a plain number widening to the plain number {@code wide}. */
        static boolean widens(SchemaNode narrow, SchemaNode wide) {
            if (!(narrow instanceof SchemaNode.Primitive from) || !(wide instanceof SchemaNode.Primitive to)) {
                return false;
            }
            if (from.repetition() == Repetition.REPEATED || to.repetition() == Repetition.REPEATED) {
                return false;
            }
            boolean intToLong = isPlainSignedInt32(from) && isPlainSignedInt64(to);
            boolean floatToDouble = isUnannotated(from, PrimitiveKind.FLOAT) && isUnannotated(to, PrimitiveKind.DOUBLE);
            return intToLong || floatToDouble;
        }

        static boolean isGeoAnnotated(SchemaNode node) {
            return node instanceof SchemaNode.Primitive primitive
                    && primitive.kind() == PrimitiveKind.BYTE_ARRAY
                    && primitive.logicalType().map(ColumnTypes::isGeoType).orElse(false);
        }

        /**
         * Whether a node is a plain signed integer: INT32 without annotation or with a signed 8, 16 or 32-bit
         * annotation, or INT64 without annotation or with a signed 64-bit annotation.
         */
        static boolean isPlainSignedInteger(SchemaNode node) {
            return node instanceof SchemaNode.Primitive primitive
                    && (isPlainSignedInt32(primitive) || isPlainSignedInt64(primitive));
        }

        static SchemaNode withoutAnnotation(SchemaNode node) {
            return switch (node) {
                case SchemaNode.Primitive p ->
                    new SchemaNode.Primitive(
                            p.name(), p.repetition(), p.kind(), p.typeLength(), Optional.empty(), p.fieldId());
                case SchemaNode.Group g ->
                    new SchemaNode.Group(g.name(), g.repetition(), g.children(), Optional.empty(), g.fieldId());
            };
        }

        static SchemaNode withRepetition(SchemaNode node, Repetition repetition) {
            return switch (node) {
                case SchemaNode.Primitive p ->
                    new SchemaNode.Primitive(
                            p.name(), repetition, p.kind(), p.typeLength(), p.logicalType(), p.fieldId());
                case SchemaNode.Group g ->
                    new SchemaNode.Group(g.name(), repetition, g.children(), g.logicalType(), g.fieldId());
            };
        }

        static boolean sameGroupKind(SchemaNode first, SchemaNode second) {
            return first instanceof SchemaNode.Group a
                    && second instanceof SchemaNode.Group b
                    && GroupKind.of(a) == GroupKind.of(b);
        }

        /** The type of a node for a message: {@code INT32}, {@code INT32 (DATE)}, a group as {@code struct}. */
        static String describe(SchemaNode node) {
            return switch (node) {
                case SchemaNode.Primitive p -> describePrimitive(p);
                case SchemaNode.Group g -> GroupKind.of(g).name().toLowerCase(Locale.ROOT);
            };
        }

        private static Optional<String> differenceAt(SchemaNode first, SchemaNode second, String path, boolean top) {
            if (!sameRepetition(first, second, top) || !sameNodeType(first, second, top)) {
                return Optional.of(path);
            }
            if (first instanceof SchemaNode.Group a && second instanceof SchemaNode.Group b) {
                return childrenDifference(a, b, path);
            }
            return Optional.empty();
        }

        // At the top level a file may hold a column as required and another file as optional; a repeated column is a
        // list and cannot match a single value.
        private static boolean sameRepetition(SchemaNode first, SchemaNode second, boolean top) {
            if (top) {
                boolean firstRepeated = first.repetition() == Repetition.REPEATED;
                boolean secondRepeated = second.repetition() == Repetition.REPEATED;
                return firstRepeated == secondRepeated;
            }
            return first.repetition() == second.repetition();
        }

        private static boolean sameNodeType(SchemaNode first, SchemaNode second, boolean top) {
            if (first instanceof SchemaNode.Primitive a && second instanceof SchemaNode.Primitive b) {
                return a.kind() == b.kind()
                        && a.typeLength().equals(b.typeLength())
                        && comparedAnnotation(a, top).equals(comparedAnnotation(b, top));
            }
            if (first instanceof SchemaNode.Group a && second instanceof SchemaNode.Group b) {
                return a.logicalType().equals(b.logicalType());
            }
            return false;
        }

        private static Optional<LogicalType> comparedAnnotation(SchemaNode.Primitive primitive, boolean top) {
            boolean geoAtTop = top && isGeoAnnotated(primitive);
            if (geoAtTop || isPlainSignedInteger(primitive)) {
                return Optional.empty();
            }
            return primitive.logicalType();
        }

        private static Optional<String> childrenDifference(
                SchemaNode.Group first, SchemaNode.Group second, String path) {
            List<SchemaNode> firstChildren = first.children();
            List<SchemaNode> secondChildren = second.children();
            int count = Math.max(firstChildren.size(), secondChildren.size());
            for (int i = 0; i < count; i++) {
                if (i >= firstChildren.size()) {
                    return Optional.of(path + "." + secondChildren.get(i).name());
                }
                SchemaNode firstChild = firstChildren.get(i);
                String childPath = path + "." + firstChild.name();
                if (i >= secondChildren.size()) {
                    return Optional.of(childPath);
                }
                SchemaNode secondChild = secondChildren.get(i);
                if (!firstChild.name().equals(secondChild.name())) {
                    return Optional.of(childPath);
                }
                Optional<String> difference = differenceAt(firstChild, secondChild, childPath, false);
                if (difference.isPresent()) {
                    return difference;
                }
            }
            return Optional.empty();
        }

        private static boolean isPlainSignedInt32(SchemaNode.Primitive primitive) {
            if (primitive.kind() != PrimitiveKind.INT32) {
                return false;
            }
            Optional<LogicalType> annotation = primitive.logicalType();
            return annotation.isEmpty()
                    || (annotation.get() instanceof LogicalType.IntType(byte bitWidth, boolean signed)
                            && signed
                            && (bitWidth == 8 || bitWidth == 16 || bitWidth == 32));
        }

        private static boolean isPlainSignedInt64(SchemaNode.Primitive primitive) {
            if (primitive.kind() != PrimitiveKind.INT64) {
                return false;
            }
            Optional<LogicalType> annotation = primitive.logicalType();
            return annotation.isEmpty()
                    || (annotation.get() instanceof LogicalType.IntType(byte bitWidth, boolean signed)
                            && signed
                            && bitWidth == 64);
        }

        private static boolean isUnannotated(SchemaNode.Primitive primitive, PrimitiveKind kind) {
            return primitive.kind() == kind && primitive.logicalType().isEmpty();
        }

        private static boolean isGeoType(LogicalType logicalType) {
            return logicalType instanceof LogicalType.Geometry || logicalType instanceof LogicalType.Geography;
        }

        private static String describePrimitive(SchemaNode.Primitive primitive) {
            StringBuilder type = new StringBuilder();
            if (primitive.repetition() == Repetition.REPEATED) {
                type.append("repeated ");
            }
            type.append(primitive.kind());
            primitive
                    .typeLength()
                    .ifPresent(length -> type.append('(').append(length).append(')'));
            primitive
                    .logicalType()
                    .ifPresent(annotation -> type.append(" (")
                            .append(describeAnnotation(annotation))
                            .append(')'));
            return type.toString();
        }

        private static String describeAnnotation(LogicalType annotation) {
            return switch (annotation) {
                case LogicalType.StringType _ -> "STRING";
                case LogicalType.MapType _ -> "MAP";
                case LogicalType.ListType _ -> "LIST";
                case LogicalType.EnumType _ -> "ENUM";
                case LogicalType.DateType _ -> "DATE";
                case LogicalType.UnknownType _ -> "UNKNOWN";
                case LogicalType.Unrecognized(int fieldId) -> "UNRECOGNIZED(" + fieldId + ")";
                case LogicalType.JsonType _ -> "JSON";
                case LogicalType.BsonType _ -> "BSON";
                case LogicalType.UuidType _ -> "UUID";
                case LogicalType.Float16Type _ -> "FLOAT16";
                case LogicalType.Decimal(int scale, int precision) -> "DECIMAL(" + precision + "," + scale + ")";
                case LogicalType.Time(boolean utc, LogicalType.TimeUnit unit) -> "TIME(" + timeDetail(utc, unit) + ")";
                case LogicalType.Timestamp(boolean utc, LogicalType.TimeUnit unit) ->
                    "TIMESTAMP(" + timeDetail(utc, unit) + ")";
                case LogicalType.IntType(byte bitWidth, boolean signed) ->
                    "INT(" + bitWidth + (signed ? ", signed" : ", unsigned") + ")";
                case LogicalType.Variant _ -> "VARIANT";
                case LogicalType.Geometry _ -> "GEOMETRY";
                case LogicalType.Geography _ -> "GEOGRAPHY";
            };
        }

        private static String timeDetail(boolean adjustedToUtc, LogicalType.TimeUnit unit) {
            return adjustedToUtc ? unit + ", UTC" : unit.toString();
        }
    }
}
