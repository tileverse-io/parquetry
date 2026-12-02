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

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import io.tileverse.parquetry.columnar.ConstantLeaves;
import io.tileverse.parquetry.filter.ConstantColumn;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.filter.prune.ColumnStatistics;
import io.tileverse.parquetry.filter.prune.FileStats;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

/**
 * Binds a dataset's Hive partition keys and turns a file's path partition values into pruning {@link FileStats}. Each
 * bound key contributes an exact ({@code min == max}) per-column statistic, which lets the existing
 * {@link io.tileverse.parquetry.filter.prune.FilePruner} skip a file whose partition value cannot match.
 *
 * <p>A key that is a top-level physical column in the schema binds PHYSICAL: its path value is parsed against the
 * column's physical and logical type. A key with no matching schema column (a path-only Hive column) binds SYNTHETIC:
 * its type is inferred from the path values across all files ({@link PartitionTypeInference#inferConsistent}), and the
 * dataset presents an appended column the reader fills with the file's path value as a constant.
 * {@link #syntheticLeaves} yields those appended schema leaves and {@link #constantsFor} the per-file constant output
 * columns; both agree with the constant leaf materialized into a shaped batch for the same value.
 *
 * <p>A key may be missing from the path of some files, or hold Hive's null partition
 * ({@code __HIVE_DEFAULT_PARTITION__}). A synthetic key reads as null for such a file: {@link #nullColumns} names it,
 * and its statistics count only nulls. A physical key may be a column of some files only. A file without the column
 * presents the path value, parsed as the type of the column, as a constant ({@link #constantMap}). A file with neither
 * the column nor a path value reads null, as for any column missing from a file.
 *
 * <p>The statistic of a key column gives its path value as both bounds, and no null count. A file holding the column
 * may store nulls below a folder naming a value.
 *
 * <p>For a file holding the column, a path value contributes no statistic when it does not parse as the type of the
 * column (an unparseable number, the null partition, an unsupported physical kind). It contributes none either when the
 * parsed value does not have the type of the column, as for a decimal, a timestamp or a fixed-length binary column. The
 * footer statistics of the column then apply to that file. For a file without the column, such a value fails the build
 * of the dataset, as does a key column of another type, such as a decimal ({@link #requireReadable}).
 */
public final class HivePartitioning {

    private final Map<String, BoundKey> boundKeys;

    private HivePartitioning(Map<String, BoundKey> boundKeys) {
        this.boundKeys = boundKeys;
    }

    /** A bound partition key: a column of the files of the dataset, or a path-only key. */
    private sealed interface BoundKey {

        /** A key naming a top-level column of the dataset. Path values parse as the type of {@code column}. */
        record ColumnKey(SchemaNode.Primitive column) implements BoundKey {}

        /** A key found only in paths, presented as an appended column of the {@link PartitionKind} of its values. */
        record PathOnlyKey(PartitionKind partitionKind) implements BoundKey {}
    }

    /** Whether any partition key was bound (the dataset is partitioned, physically or synthetically). */
    public boolean isPartitioned() {
        return !boundKeys.isEmpty();
    }

    /** Whether any partition key is synthetic (path-only, presented as an appended column). */
    public boolean hasSynthetic() {
        return boundKeys.values().stream().anyMatch(BoundKey.PathOnlyKey.class::isInstance);
    }

    /**
     * Binds the partition keys found across {@code perFilePartitions} against {@code schema}, in first-seen key order.
     * A key matching a top-level physical column binds physical; any other key binds synthetic from its path values. A
     * key may be missing from the path of some files, and its value may be the null partition.
     */
    public static HivePartitioning bind(List<Map<String, String>> perFilePartitions, ParquetSchema schema) {
        Objects.requireNonNull(perFilePartitions, "perFilePartitions");
        Objects.requireNonNull(schema, "schema");
        List<String> orderedKeys = orderedKeys(perFilePartitions);
        Map<String, BoundKey> bound = new LinkedHashMap<>();
        for (String key : orderedKeys) {
            bound.put(key, bindKey(key, schema, perFilePartitions));
        }
        return new HivePartitioning(bound);
    }

    private static List<String> orderedKeys(List<Map<String, String>> perFilePartitions) {
        Set<String> keys = new LinkedHashSet<>();
        for (Map<String, String> partitions : perFilePartitions) {
            keys.addAll(partitions.keySet());
        }
        return new ArrayList<>(keys);
    }

    private static BoundKey bindKey(String key, ParquetSchema schema, List<Map<String, String>> perFilePartitions) {
        Optional<SchemaNode> node = schema.find(ColumnPath.of(key));
        if (node.isPresent()) {
            return bindAgainstExistingColumn(key, node.get());
        }
        return bindPathOnly(key, perFilePartitions);
    }

    /**
     * Binds a partition key that names an existing top-level column. A non-repeated primitive binds physical. Any other
     * existing column (a group or a repeated primitive) cannot be a partition column, and appending a synthetic leaf of
     * the same name would yield two top-level columns named identically; this is rejected.
     */
    private static BoundKey bindAgainstExistingColumn(String key, SchemaNode node) {
        if (isTopLevelPhysical(node)) {
            return new BoundKey.ColumnKey((SchemaNode.Primitive) node);
        }
        throw new IllegalStateException(
                "hive partition key '" + key + "' collides with a non-scalar column of the same name");
    }

    private static boolean isTopLevelPhysical(SchemaNode node) {
        return node instanceof SchemaNode.Primitive primitive && primitive.repetition() != Repetition.REPEATED;
    }

    /**
     * Binds a path-only key. Its type comes from its values, without the null partitions. A key without values is a
     * string.
     */
    private static BoundKey bindPathOnly(String key, List<Map<String, String>> perFilePartitions) {
        List<String> values = nonNullValuesOf(key, perFilePartitions);
        PartitionKind partitionKind = PartitionTypeInference.inferConsistent(values);
        return new BoundKey.PathOnlyKey(partitionKind);
    }

    private static List<String> nonNullValuesOf(String key, List<Map<String, String>> perFilePartitions) {
        List<String> values = new ArrayList<>();
        for (Map<String, String> partitions : perFilePartitions) {
            String value = partitions.get(key);
            if (!isNull(value)) {
                values.add(value);
            }
        }
        return values;
    }

    /** The appended schema leaves for the synthetic keys, in key order. */
    public List<SchemaNode.Primitive> syntheticLeaves() {
        List<SchemaNode.Primitive> leaves = new ArrayList<>();
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            if (entry.getValue() instanceof BoundKey.PathOnlyKey(PartitionKind partitionKind)) {
                leaves.add(syntheticLeaf(entry.getKey(), partitionKind));
            }
        }
        return leaves;
    }

    private static SchemaNode.Primitive syntheticLeaf(String key, PartitionKind partitionKind) {
        return ConstantLeaves.primitiveFor(key, representativeValue(partitionKind), syntheticFieldId());
    }

    /**
     * A constant {@link Value} of the same shape a synthetic column of this {@link PartitionKind} coerces its path
     * values to. Routing through it reaches the one {@link ConstantLeaves} mapping, which keeps a synthetic column's
     * advertised {@link FilesetDataset#schema()} leaf and the read-batch leaf agreeing on physical kind and logical
     * type. The value content is irrelevant here; only its shape selects the leaf type.
     */
    private static Value representativeValue(PartitionKind partitionKind) {
        return switch (partitionKind) {
            case LONG -> new Value.LongVal(0L);
            case DOUBLE -> new Value.DoubleVal(0.0);
            case DATE -> new Value.DateVal(LocalDate.EPOCH);
            case STRING -> new Value.StringVal("");
        };
    }

    /**
     * A field id for an appended synthetic leaf. Synthesized field ids are presentational only; column resolution is by
     * name, not by id, which keeps a constant id from colliding with how a leaf is later matched.
     */
    private static int syntheticFieldId() {
        return -1;
    }

    /**
     * Pruning stats for one file from its path {@code partitionValues} and {@code recordCount}. A path value gives an
     * exact ({@code min == max}) stat: a synthetic value its coerced constant, a physical value its value parsed as the
     * type of the column. A physical value that does not parse, or parses to a value of another type, contributes no
     * stat; the footer statistics of the column then apply. The stat of a physical value has no null count, because the
     * file may store nulls in the column. A synthetic key without a value for the file counts only nulls.
     */
    public FileStats fileStats(Map<String, String> partitionValues, long recordCount) {
        FileStats.Builder builder = FileStats.builder().recordCount(recordCount);
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            String rawValue = partitionValues.get(entry.getKey());
            Optional<ColumnStatistics> statistics = statisticsOf(entry.getValue(), rawValue, recordCount);
            ColumnPath path = ColumnPath.of(entry.getKey());
            statistics.ifPresent(columnStatistics -> builder.column(path, columnStatistics));
        }
        return builder.build();
    }

    private static Optional<ColumnStatistics> statisticsOf(BoundKey key, String rawValue, long recordCount) {
        return switch (key) {
            case BoundKey.ColumnKey(SchemaNode.Primitive column) ->
                typedPathValue(column, rawValue).map(value -> keyColumnStatistics(value, recordCount));
            case BoundKey.PathOnlyKey(PartitionKind partitionKind) ->
                Optional.of(pathOnlyStatistics(partitionKind, rawValue, recordCount));
        };
    }

    /**
     * The path value of a key column, when it parses as a value with the type of the column. The path value 12 of a
     * DECIMAL(9,2) column parses as the integer 12, while the file stores 1200: such a value gives no statistic.
     */
    private static Optional<Value> typedPathValue(SchemaNode.Primitive column, String rawValue) {
        Optional<Value> parsed = parse(column, rawValue);
        return parsed.filter(value -> hasTypeOf(value, column));
    }

    private static ColumnStatistics pathOnlyStatistics(PartitionKind partitionKind, String rawValue, long recordCount) {
        if (isNull(rawValue)) {
            return onlyNullStatistics(recordCount);
        }
        return exactStatistics(coerce(partitionKind, rawValue), recordCount);
    }

    /** The statistics of a key column from its path value. The file may store nulls: the null count is unknown. */
    private static ColumnStatistics keyColumnStatistics(Value value, long recordCount) {
        OptionalLong unknownNulls = OptionalLong.empty();
        return new ColumnStatistics(Optional.of(value), Optional.of(value), unknownNulls, OptionalLong.of(recordCount));
    }

    private static ColumnStatistics exactStatistics(Value value, long recordCount) {
        return new ColumnStatistics(
                Optional.of(value), Optional.of(value), OptionalLong.of(0), OptionalLong.of(recordCount));
    }

    private static ColumnStatistics onlyNullStatistics(long recordCount) {
        OptionalLong rows = OptionalLong.of(recordCount);
        return new ColumnStatistics(Optional.empty(), Optional.empty(), rows, rows);
    }

    /**
     * Rejects a path value standing for a column missing from the file, when the file could not present it. The value
     * must parse as the type of the column, and the constant read from it must have that type: a plain number, a
     * boolean, a date or a string. A decimal, a timestamp or a binary column cannot take its value from a path. A date
     * must lie within the days of INT32 stored by a DATE column.
     *
     * @param partitionValues the path values of the file
     * @param missingColumns the columns of the dataset missing from the file
     * @param location the location of the file, used in the message
     * @throws ParquetSchemaException naming the key, the type of the column and the file
     */
    public void requireReadable(Map<String, String> partitionValues, Set<ColumnPath> missingColumns, String location) {
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            String key = entry.getKey();
            String rawValue = partitionValues.get(key);
            if (entry.getValue() instanceof BoundKey.ColumnKey(SchemaNode.Primitive column)
                    && fillsMissingColumn(key, missingColumns, rawValue)) {
                requirePathConstant(key, column, rawValue, location);
            }
        }
    }

    private static void requirePathConstant(String key, SchemaNode.Primitive column, String rawValue, String location) {
        String type = FileSchemaUnion.describeType(column);
        Optional<Value> value = parse(column, rawValue);
        if (value.isEmpty()) {
            throw new ParquetSchemaException("hive key '%s' of '%s' has the value '%s', which does not parse as %s"
                    .formatted(key, location, rawValue, type));
        }
        Value constant = value.orElseThrow();
        if (!hasTypeOf(constant, column)) {
            throw new ParquetSchemaException("hive key '%s' of type %s cannot take its value from the path of '%s'"
                    .formatted(key, type, location));
        }
        if (isDateBeyondInt32(constant)) {
            throw new ParquetSchemaException(
                    "hive key '%s' of '%s' has the value '%s', which lies beyond the dates of %s"
                            .formatted(key, location, rawValue, type));
        }
    }

    /**
     * Whether the column leaf of a constant has the type of {@code column}. The annotation of a plain signed integer
     * counts as no annotation, as in the union of file schemas ({@link FileSchemaUnion#isPlainSignedInteger}).
     */
    private static boolean hasTypeOf(Value constant, SchemaNode.Primitive column) {
        ConstantLeaves.LeafType leaf = ConstantLeaves.kindAndLogicalType(constant);
        return leaf.kind() == column.kind() && leaf.logicalType().equals(comparedAnnotation(column));
    }

    /** Whether a constant is a date beyond the days of INT32 stored by a DATE column. A read of it would fail. */
    private static boolean isDateBeyondInt32(Value constant) {
        if (!(constant instanceof Value.DateVal(LocalDate date))) {
            return false;
        }
        long epochDay = date.toEpochDay();
        return epochDay != (int) epochDay;
    }

    private static Optional<LogicalType> comparedAnnotation(SchemaNode.Primitive column) {
        if (FileSchemaUnion.isPlainSignedInteger(column)) {
            return Optional.empty();
        }
        return column.logicalType();
    }

    /** The constant output columns for the synthetic keys with a value in {@code partitionValues}, in key order. */
    public List<ConstantColumn> constantsFor(Map<String, String> partitionValues) {
        List<ConstantColumn> constants = new ArrayList<>();
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            String rawValue = partitionValues.get(entry.getKey());
            if (entry.getValue() instanceof BoundKey.PathOnlyKey(PartitionKind partitionKind) && !isNull(rawValue)) {
                Value value = coerce(partitionKind, rawValue);
                constants.add(new ConstantColumn(ColumnPath.of(entry.getKey()), value));
            }
        }
        return constants;
    }

    /**
     * The constant columns of one file: its synthetic keys with a value (see {@link #constantsFor}), and its key
     * columns missing from the file with a value in the path. The path value of a key column is parsed as the type of
     * the column; the build of the dataset checked that it parses ({@link #requireReadable}).
     *
     * @param partitionValues the path values of the file
     * @param missingColumns the columns of the dataset missing from the file
     */
    public Map<ColumnPath, Value> constantMap(Map<String, String> partitionValues, Set<ColumnPath> missingColumns) {
        Map<ColumnPath, Value> constants = new LinkedHashMap<>();
        for (ConstantColumn constant : constantsFor(partitionValues)) {
            constants.put(constant.path(), constant.value());
        }
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            String key = entry.getKey();
            String rawValue = partitionValues.get(key);
            if (entry.getValue() instanceof BoundKey.ColumnKey(SchemaNode.Primitive column)
                    && fillsMissingColumn(key, missingColumns, rawValue)) {
                parse(column, rawValue).ifPresent(value -> constants.put(ColumnPath.of(key), value));
            }
        }
        return constants;
    }

    /**
     * The synthetic columns whose value is null for a file: the keys missing from its path, and the keys holding the
     * null partition.
     */
    public Set<ColumnPath> nullColumns(Map<String, String> partitionValues) {
        Objects.requireNonNull(partitionValues, "partitionValues");
        Set<ColumnPath> nulls = new LinkedHashSet<>();
        for (Map.Entry<String, BoundKey> entry : boundKeys.entrySet()) {
            String rawValue = partitionValues.get(entry.getKey());
            if (entry.getValue() instanceof BoundKey.PathOnlyKey && isNull(rawValue)) {
                nulls.add(ColumnPath.of(entry.getKey()));
            }
        }
        return nulls;
    }

    /** Whether the path value of a key column stands for that column, missing from the file. */
    private static boolean fillsMissingColumn(String key, Set<ColumnPath> missingColumns, String rawValue) {
        return !isNull(rawValue) && missingColumns.contains(ColumnPath.of(key));
    }

    /** Whether a file has no value for a key. The key is then missing from its path, or holds the null partition. */
    private static boolean isNull(String rawValue) {
        return rawValue == null || PartitionValueParser.isNullPartition(rawValue);
    }

    private static Optional<Value> parse(SchemaNode.Primitive column, String rawValue) {
        return PartitionValueParser.parse(rawValue, column.kind(), column.logicalType());
    }

    private static Value coerce(PartitionKind partitionKind, String rawValue) {
        return switch (partitionKind) {
            case LONG -> new Value.LongVal(Long.parseLong(rawValue));
            case DOUBLE -> new Value.DoubleVal(Double.parseDouble(rawValue));
            case DATE -> new Value.DateVal(LocalDate.parse(rawValue));
            case STRING -> new Value.StringVal(rawValue);
        };
    }
}
