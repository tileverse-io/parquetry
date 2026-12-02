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
package io.tileverse.parquetry.columnar;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

/**
 * Produces a read's result columns from a decoded physical batch, and selects a subset by name.
 *
 * <p>{@link #produce} reshapes a decoded batch into a {@link Projection.Of} produce set: each {@link Projection.Column}
 * passes a physical column through (renamed, reordered, or dropped), widens one to a broader primitive type, fills a
 * constant for every row, or adds an all-null column of any type. {@link #select} narrows and reorders an
 * already-produced batch to a list of output names. Physical passthrough reuses the decoded vector zero-copy; closing
 * the produced or selected batch closes the base it was built from.
 *
 * <p>A {@link Projection.Column.Physical} column whose name equals its source is a pass-through. Its source may be a
 * leaf at any depth or a group. A pass-through keeps the structure of the source schema: the produced schema holds the
 * top-level node of the source, narrowed to the pass-through sources below it, and the produced batch holds the entries
 * of the base batch for the paths of that node, as assembled by the read. A nested column therefore keeps its wrapper
 * vector and its visible leaves.
 *
 * <p>A {@link Projection.Column.Absent} column is a top-level node with the type given to it: a leaf or a group. Its
 * entries in the produced batch have the shape of a decoded column of that type, with null rows. The other columns are
 * top-level leaves.
 *
 * <p>The produced schema is name-addressed, not field-id-addressed, hence produced top-level columns get fresh
 * synthetic field ids (their positions in the produce/select order). Two columns sourced from one physical column
 * therefore stay distinct. Duplicate names are rejected.
 */
public final class OutputBatches {

    private OutputBatches() {}

    /**
     * The produce-ordered schema for {@code of}, with types resolved against {@code sourceSchema}. Top-level columns
     * appear in the order of the first column of {@code of} under each top-level name.
     */
    public static ParquetSchema producedSchema(ParquetSchema sourceSchema, Projection.Of of) {
        ParquetSchema passThroughSchema = passThroughSchema(sourceSchema, of);
        Map<String, SchemaNode> topLevelByName = new LinkedHashMap<>();
        Set<String> passThroughNames = new HashSet<>();
        for (Projection.Column column : of.columns()) {
            int fieldId = topLevelByName.size();
            if (isPassThrough(column)) {
                String name = topLevelName(column.name());
                if (passThroughNames.add(name)) {
                    SchemaNode node = passThroughNode(passThroughSchema, name, fieldId);
                    rejectDuplicateName(topLevelByName.put(name, node) != null, column.name());
                }
            } else {
                SchemaNode node = nodeFor(column, sourceSchema, fieldId);
                rejectDuplicateName(topLevelByName.put(node.name(), node) != null, column.name());
            }
        }
        return schemaFrom(sourceSchema, List.copyOf(topLevelByName.values()));
    }

    /**
     * The produced batch built from {@code base} per {@code of}, in produce order, under the precomputed
     * {@code producedSchema} (see {@link #producedSchema(ParquetSchema, Projection.Of)}). The produced batch owns
     * {@code base}: closing it closes the base, and a failure to shape closes the base before it is thrown.
     */
    public static ParquetRecordBatch produce(ParquetRecordBatch base, Projection.Of of, ParquetSchema producedSchema) {
        try {
            return shaped(base, of, producedSchema);
        } catch (RuntimeException failure) {
            closeAfterFailure(base, failure);
            throw failure;
        }
    }

    private static ParquetRecordBatch shaped(ParquetRecordBatch base, Projection.Of of, ParquetSchema producedSchema) {
        Map<ColumnPath, ColumnVector> byName =
                HashMap.newHashMap(base.columns().size() + of.columns().size());
        Set<ColumnPath> passThroughNames = new HashSet<>();
        for (Projection.Column column : of.columns()) {
            if (isPassThrough(column)) {
                passThroughNames.add(ColumnPath.of(topLevelName(column.name())));
            } else {
                putProducedEntries(column, base, byName);
            }
        }
        for (ColumnPath name : passThroughNames) {
            copyPassThrough(base, name, producedSchema, byName);
        }
        DefaultParquetRecordBatch result = DefaultParquetRecordBatch.ofHeap(producedSchema, byName, base.rowCount());
        result.attachReleaseAction(base::close);
        return result;
    }

    // The caller handed the base batch over: nothing else releases it when the shaping fails.
    private static void closeAfterFailure(ParquetRecordBatch base, RuntimeException failure) {
        try {
            base.close();
        } catch (RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    /**
     * Narrows and reorders {@code produced}'s columns to {@code outputColumns} by name. Top-level columns get fresh
     * field ids. A top-level group keeps its node, the field ids of its children, and the entries at and below it.
     */
    public static ParquetRecordBatch select(ParquetRecordBatch produced, List<ColumnPath> outputColumns) {
        Map<ColumnPath, ColumnVector> byName = LinkedHashMap.newLinkedHashMap(outputColumns.size());
        List<SchemaNode> nodes = new ArrayList<>(outputColumns.size());
        ParquetSchema producedSchema = produced.projectedSchema();
        for (int fieldId = 0; fieldId < outputColumns.size(); fieldId++) {
            ColumnPath name = outputColumns.get(fieldId);
            Optional<SchemaNode.Group> group = topLevelGroup(producedSchema, name);
            if (group.isPresent()) {
                copyEntriesAtAndBelow(produced, name, producedSchema, byName);
                nodes.add(withFieldId(group.get(), fieldId));
            } else {
                rejectDuplicateName(byName.put(name, producedVector(produced, name)) != null, name);
                nodes.add(renamed(sourceLeaf(producedSchema, name), name.name(), fieldId));
            }
        }
        ParquetSchema schema = schemaFrom(producedSchema, nodes);
        DefaultParquetRecordBatch result = DefaultParquetRecordBatch.ofHeap(schema, byName, produced.rowCount());
        result.attachReleaseAction(produced::close);
        return result;
    }

    /** A pass-through presents a physical column under its own path; it may name a group or a leaf at any depth. */
    private static boolean isPassThrough(Projection.Column column) {
        return column instanceof Projection.Column.Physical(ColumnPath name, ColumnPath source) && name.equals(source);
    }

    private static String topLevelName(ColumnPath path) {
        return path.part(0);
    }

    /** The source schema narrowed to the pass-through sources of {@code of}. */
    private static ParquetSchema passThroughSchema(ParquetSchema sourceSchema, Projection.Of of) {
        Set<ColumnPath> sources = new LinkedHashSet<>();
        for (Projection.Column column : of.columns()) {
            if (isPassThrough(column)) {
                sources.add(column.name());
            }
        }
        return sourceSchema.project(sources);
    }

    private static SchemaNode passThroughNode(ParquetSchema passThroughSchema, String topLevelName, int fieldId) {
        SchemaNode node = passThroughSchema
                .find(ColumnPath.of(topLevelName))
                .orElseThrow(() -> new IllegalArgumentException("no source column for " + topLevelName));
        return withFieldId(node, fieldId);
    }

    private static SchemaNode withFieldId(SchemaNode node, int fieldId) {
        return switch (node) {
            case SchemaNode.Primitive leaf -> renamed(leaf, leaf.name(), fieldId);
            case SchemaNode.Group group ->
                new SchemaNode.Group(group.name(), group.repetition(), group.children(), group.logicalType(), fieldId);
        };
    }

    private static void rejectDuplicateName(boolean taken, ColumnPath name) {
        if (taken) {
            throw new IllegalArgumentException("duplicate output column name " + name);
        }
    }

    /**
     * Copies the pass-through column {@code name} of {@code base}. A primitive is one entry, found by a lookup. A group
     * has entries below its name, found by a scan of the base columns.
     */
    private static void copyPassThrough(
            ParquetRecordBatch base,
            ColumnPath name,
            ParquetSchema producedSchema,
            Map<ColumnPath, ColumnVector> target) {
        SchemaNode node = producedSchema
                .find(name)
                .orElseThrow(
                        () -> new IllegalArgumentException("pass-through column not in the produced schema: " + name));
        boolean group = node instanceof SchemaNode.Group;
        if (group) {
            copyEntriesAtAndBelow(base, name, producedSchema, target);
            return;
        }
        ColumnVector vector = base.columns().get(name);
        if (vector == null) {
            throw notDecoded(name);
        }
        rejectDuplicateName(target.put(name, vector) != null, name);
    }

    /**
     * Copies the entries of {@code batch} at and below the top-level {@code name} with a path in {@code schema}: the
     * wrapper vector of a group and the leaves left visible by the assembly. A leaf of the group decoded for another
     * column has no path in {@code schema}, and its entry is left out.
     *
     * @throws IllegalStateException when the batch holds no such entry for {@code name}
     */
    private static void copyEntriesAtAndBelow(
            ParquetRecordBatch batch, ColumnPath name, ParquetSchema schema, Map<ColumnPath, ColumnVector> target) {
        int copied = 0;
        for (Map.Entry<ColumnPath, ColumnVector> entry : batch.columns().entrySet()) {
            ColumnPath path = entry.getKey();
            if (path.isAtOrBelow(name) && schema.find(path).isPresent()) {
                rejectDuplicateName(target.put(path, entry.getValue()) != null, path);
                copied++;
            }
        }
        if (copied == 0) {
            throw notDecoded(name);
        }
    }

    private static IllegalStateException notDecoded(ColumnPath name) {
        return new IllegalStateException("pass-through column not decoded: " + name.dot());
    }

    private static Optional<SchemaNode.Group> topLevelGroup(ParquetSchema schema, ColumnPath name) {
        if (name.numParts() > 1) {
            return Optional.empty();
        }
        return schema.find(name).filter(SchemaNode.Group.class::isInstance).map(SchemaNode.Group.class::cast);
    }

    private static ColumnVector producedVector(ParquetRecordBatch produced, ColumnPath name) {
        ColumnVector vector = produced.columns().get(name);
        if (vector == null) {
            throw new IllegalArgumentException("output column not produced: " + name);
        }
        return vector;
    }

    /**
     * Puts the entries of a column other than a pass-through: one vector under its name, or, for an absent column of a
     * group type, the entries at and below its name.
     */
    private static void putProducedEntries(
            Projection.Column column, ParquetRecordBatch base, Map<ColumnPath, ColumnVector> entries) {
        ColumnPath name = column.name();
        int rowCount = base.rowCount();
        switch (column) {
            case Projection.Column.Physical(ColumnPath _, ColumnPath source) ->
                entries.put(name, base.columns().get(source));
            case Projection.Column.Promoted(ColumnPath _, ColumnPath source, PrimitiveKind target) ->
                entries.put(name, VectorWidening.widen(base.columns().get(source), target));
            case Projection.Column.Constant(ColumnPath _, Value value) ->
                entries.put(name, ConstantVectors.of(value, rowCount));
            case Projection.Column.Null(ColumnPath _, Value typeOf) ->
                entries.put(name, ConstantVectors.ofNull(typeOf, rowCount));
            case Projection.Column.Absent(ColumnPath _, SchemaNode type) ->
                entries.putAll(ConstantVectors.ofNull(name, type, rowCount));
            case Projection.Column.RowPosition _, Projection.Column.Coalesce _ ->
                entries.put(name, synthesizedVector(name, base));
        }
    }

    private static ColumnVector synthesizedVector(ColumnPath name, ParquetRecordBatch base) {
        ColumnVector synthesized = base.columns().get(name);
        if (synthesized == null) {
            throw new IllegalStateException("synthesized column not built: " + name);
        }
        return synthesized;
    }

    private static SchemaNode nodeFor(Projection.Column column, ParquetSchema sourceSchema, int fieldId) {
        return switch (column) {
            case Projection.Column.Physical(ColumnPath name, ColumnPath source) ->
                renamed(sourceLeaf(sourceSchema, source), name.name(), fieldId);
            case Projection.Column.Promoted(ColumnPath name, ColumnPath _, PrimitiveKind target) ->
                promotedLeaf(name.name(), target, fieldId);
            case Projection.Column.Constant(ColumnPath name, Value value) ->
                ConstantLeaves.primitiveFor(name.name(), value, fieldId);
            case Projection.Column.Null(ColumnPath name, Value typeOf) ->
                ConstantLeaves.primitiveFor(name.name(), typeOf, fieldId);
            case Projection.Column.Absent(ColumnPath name, SchemaNode type) -> absentNode(name.name(), type, fieldId);
            case Projection.Column.RowPosition(ColumnPath name, long _) -> rowPositionLeaf(name.name(), fieldId);
            // The coalesced column is a never-null INT64: the fallback fills every cell the source leaves null.
            case Projection.Column.Coalesce(ColumnPath name, ColumnPath _, Projection.Column.Coalesce.Fallback _) ->
                rowPositionLeaf(name.name(), fieldId);
        };
    }

    /** The node of an absent column: {@code type} under the column name, optional at the top. */
    private static SchemaNode absentNode(String outputName, SchemaNode type, int fieldId) {
        return switch (type) {
            case SchemaNode.Primitive leaf ->
                new SchemaNode.Primitive(
                        outputName, Repetition.OPTIONAL, leaf.kind(), leaf.typeLength(), leaf.logicalType(), fieldId);
            case SchemaNode.Group group ->
                new SchemaNode.Group(outputName, Repetition.OPTIONAL, group.children(), group.logicalType(), fieldId);
        };
    }

    /** The schema leaf for a synthesized row-position column: a never-null {@code INT64} top-level column. */
    public static SchemaNode.Primitive rowPositionLeaf(String outputName, int outputFieldId) {
        return new SchemaNode.Primitive(
                outputName,
                Repetition.REQUIRED,
                PrimitiveKind.INT64,
                OptionalInt.empty(),
                Optional.empty(),
                outputFieldId);
    }

    private static SchemaNode.Primitive sourceLeaf(ParquetSchema sourceSchema, ColumnPath source) {
        SchemaNode node = sourceSchema
                .find(source)
                .orElseThrow(() -> new IllegalArgumentException("no source leaf for " + source));
        if (node instanceof SchemaNode.Primitive primitive) {
            return primitive;
        }
        throw new IllegalArgumentException("source " + source + " is not a leaf column");
    }

    private static SchemaNode.Primitive renamed(SchemaNode.Primitive leaf, String outputName, int outputFieldId) {
        return new SchemaNode.Primitive(
                outputName, leaf.repetition(), leaf.kind(), leaf.typeLength(), leaf.logicalType(), outputFieldId);
    }

    private static SchemaNode.Primitive promotedLeaf(String outputName, PrimitiveKind target, int outputFieldId) {
        return new SchemaNode.Primitive(
                outputName, Repetition.OPTIONAL, target, OptionalInt.empty(), Optional.empty(), outputFieldId);
    }

    private static ParquetSchema schemaFrom(ParquetSchema baseSchema, List<SchemaNode> outputNodes) {
        SchemaNode.Group baseRoot = baseSchema.root();
        SchemaNode.Group outputRoot = new SchemaNode.Group(
                baseRoot.name(),
                baseRoot.repetition(),
                List.copyOf(outputNodes),
                baseRoot.logicalType(),
                baseRoot.fieldId());
        return new ParquetSchema(outputRoot);
    }
}
