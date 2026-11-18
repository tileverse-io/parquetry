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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.SequencedSet;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import com.google.errorprone.annotations.MustBeClosed;

import io.tileverse.parquetry.columnar.ParquetRecordBatch;
import io.tileverse.parquetry.data.ReadOptions;
import io.tileverse.parquetry.dataset.FileSchemaUnion.ColumnShape;
import io.tileverse.parquetry.dataset.FileSchemaUnion.FileShape;
import io.tileverse.parquetry.dataset.explain.DatasetExplainPlan;
import io.tileverse.parquetry.dataset.explain.FileExplain;
import io.tileverse.parquetry.dataset.explain.Outcome;
import io.tileverse.parquetry.dataset.explain.Totals;
import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.ConstantFolding;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.Query;
import io.tileverse.parquetry.filter.SpatialReadProbe;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.filter.explain.ExplainPlan;
import io.tileverse.parquetry.filter.explain.PruningDecision;
import io.tileverse.parquetry.filter.prune.FilePruner;
import io.tileverse.parquetry.filter.prune.FileStats;
import io.tileverse.parquetry.format.BoundingBox;
import io.tileverse.parquetry.internal.filter.PredicateNormalizer;
import io.tileverse.parquetry.internal.filter.spatial.BoundsAccumulator;
import io.tileverse.parquetry.internal.filter.spatial.UnitAcceptance;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.materializer.Materializer;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoColumn;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;
import io.tileverse.parquetry.schema.geo.geoparquet.GeometryColumns;

/**
 * A {@link GeoParquetDataset} composed from one or many Parquet files. Its schema is the union of the top-level columns
 * of its files (see {@link FileSchemaUnion}), and each file is read in that schema: a column missing from a file reads
 * as null for the rows of that file, and a narrower number is widened. Before each query it prunes files whose Hive
 * partition value cannot match the predicate (the same {@link FilePruner} path the Iceberg backend uses, fed from path
 * values as exact statistics) and reads only the survivors. A filter treats a column missing from a file as null:
 * {@code col = 5} skips the file, and {@code col IS NULL} keeps its rows. The dataset keeps only compact per-file
 * planning state (schema, partition values, footer-derived {@link FileStats}): each query opens a surviving file's
 * reader when its read reaches that file, at most {@code maxConcurrentFiles} at a time, and lets the reader go when the
 * file is drained. A one-file dataset is the exception - it keeps the {@link ParquetSource} the catalog's gather pass
 * already parsed, since re-decoding a single large footer per query would cost more than it retains.
 */
public final class FilesetDataset implements GeoParquetDataset {

    private final String name;
    private final FileSchemaUnion union;
    private final ParquetSource singleFile;
    private final ParquetSchema augmentedSchema;
    private final HivePartitioning partitioning;
    private final List<SchemaNode.Primitive> syntheticLeaves;
    private final List<Map<String, String>> perFilePartitions;
    private final List<ByteRangeSource> sources;
    private final List<String> locations;
    private final List<FileStats> partitionStats;
    private final DatasetCapabilities capabilities;
    private final Optional<GeoParquetMetadata> geoMetadata;
    private final Optional<ColumnPath> primaryGeometry;
    private final Optional<BoundingBox> aggregatedBounds;
    private final OpenOptions openOptions;
    private final Map<ColumnPath, String> columnsNullInSomeFiles;

    /**
     * Builds a dataset over the given files. {@code union} is the union of the schemas of the files behind
     * {@code sources}, in the same order; the catalog builds it when it gathers them. {@code singleFile} holds the
     * source already parsed by the gather pass, and is present exactly for a one-file dataset. The dataset advertises
     * cheap bounds when {@code geoMetadata} declares them, whatever {@code capabilities} says about them.
     */
    // The construction inputs are cohesive dataset state the catalog resolves in one place, not a long argument
    // list worth bundling into a parameter object.
    @SuppressWarnings("java:S107")
    public FilesetDataset(
            String name,
            FileSchemaUnion union,
            Optional<ParquetSource> singleFile,
            PartitionContext partitions,
            List<ByteRangeSource> sources,
            List<String> locations,
            DatasetCapabilities capabilities,
            Optional<GeoParquetMetadata> geoMetadata,
            OpenOptions openOptions) {
        this.name = Objects.requireNonNull(name, "name");
        this.union = Objects.requireNonNull(union, "union");
        Objects.requireNonNull(singleFile, "singleFile");
        Objects.requireNonNull(partitions, "partitions");
        if (singleFile.isPresent() != (sources.size() == 1)) {
            throw new IllegalArgumentException("a parsed source is kept exactly for a one-file dataset, got "
                    + sources.size() + " sources and singleFile " + (singleFile.isPresent() ? "present" : "absent"));
        }
        this.singleFile = singleFile.orElse(null);
        this.augmentedSchema = partitions.augmentedSchema();
        this.partitioning = partitions.partitioning();
        this.syntheticLeaves = List.copyOf(partitioning.syntheticLeaves());
        this.perFilePartitions = partitions.perFilePartitions();
        this.partitionStats = partitions.partitionStats();
        this.sources = List.copyOf(sources);
        this.locations = List.copyOf(locations);
        this.geoMetadata = Objects.requireNonNull(geoMetadata, "geoMetadata");
        this.primaryGeometry = GeometryColumns.primary(union.schema(), geoMetadata);
        this.aggregatedBounds = geoMetadata.flatMap(FilesetDataset::declaredBounds);
        Objects.requireNonNull(capabilities, "capabilities");
        this.capabilities = advertisingDeclaredBounds(capabilities, aggregatedBounds.isPresent());
        this.openOptions = Objects.requireNonNull(openOptions, "openOptions");
        this.columnsNullInSomeFiles = collectColumnsNullInSomeFiles();
    }

    /**
     * The top-level columns presented as null by some files, in the order of the schema, each with the first such file.
     * A column missing from a file counts unless the path of the file gives its value. A path-only Hive key counts when
     * the path of a file has no value for it, or the null partition.
     */
    private Map<ColumnPath, String> collectColumnsNullInSomeFiles() {
        Map<ColumnPath, String> firstFileByColumn = new HashMap<>();
        for (int index = 0; index < locations.size(); index++) {
            for (ColumnPath column : columnsReadAsNull(index)) {
                firstFileByColumn.putIfAbsent(column, locations.get(index));
            }
        }
        Map<ColumnPath, String> inSchemaOrder = new LinkedHashMap<>();
        for (SchemaNode column : augmentedSchema.root().children()) {
            ColumnPath path = ColumnPath.of(column.name());
            String location = firstFileByColumn.get(path);
            if (location != null) {
                inSchemaOrder.put(path, location);
            }
        }
        return Collections.unmodifiableMap(inSchemaOrder);
    }

    private Set<ColumnPath> columnsReadAsNull(int index) {
        Map<String, String> partitionValues = perFilePartitions.get(index);
        Set<ColumnPath> missing = new LinkedHashSet<>();
        for (ColumnShape column : union.shapeOf(index).columns()) {
            if (column instanceof ColumnShape.Missing) {
                missing.add(ColumnPath.of(column.name()));
            }
        }
        Set<ColumnPath> fromPath =
                partitioning.constantMap(partitionValues, missing).keySet();
        Set<ColumnPath> nulls = new LinkedHashSet<>(partitioning.nullColumns(partitionValues));
        for (ColumnPath column : missing) {
            if (!fromPath.contains(column)) {
                nulls.add(column);
            }
        }
        return nulls;
    }

    /**
     * The capabilities with cheap bounds advertised exactly when the dataset declares its bounds: an unfiltered bounds
     * query then answers from the declared box, and visits the files otherwise.
     */
    private static DatasetCapabilities advertisingDeclaredBounds(DatasetCapabilities given, boolean declaresBounds) {
        return new DatasetCapabilities(
                given.mergeOnRead(),
                given.fieldIdResolved(),
                given.fileStats(),
                given.fileSpatialBounds(),
                given.partitionModel(),
                given.cheapCount(),
                declaresBounds);
    }

    /**
     * The partition and synthesis inputs the catalog assembles for one dataset: the schema with synthetic partition
     * leaves appended, the bound partitioning, each file's resolved partition values, and each file's partition-derived
     * {@link FileStats} used for pruning. Lists are defensively copied.
     */
    public record PartitionContext(
            ParquetSchema augmentedSchema,
            HivePartitioning partitioning,
            List<Map<String, String>> perFilePartitions,
            List<FileStats> partitionStats) {

        public PartitionContext {
            Objects.requireNonNull(augmentedSchema, "augmentedSchema");
            Objects.requireNonNull(partitioning, "partitioning");
            perFilePartitions = List.copyOf(perFilePartitions);
            partitionStats = List.copyOf(partitionStats);
        }
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public ParquetSchema schema() {
        return augmentedSchema;
    }

    @Override
    public Optional<CatalogSnapshot> snapshot() {
        return Optional.empty();
    }

    @Override
    public DatasetCapabilities capabilities() {
        return capabilities;
    }

    @Override
    public Optional<GeoParquetMetadata> geoMetadata() {
        return geoMetadata;
    }

    @Override
    public Map<ColumnPath, String> columnsNullInSomeFiles() {
        return columnsNullInSomeFiles;
    }

    @Override
    public Optional<BoundingBox> bounds(Predicate predicate, ReadOptions options) {
        if (isUnfiltered(predicate) && aggregatedBounds.isPresent()) {
            return aggregatedBounds;
        }
        // No aggregated metadata box exists when the files' geo metadata declares no bbox (or there is no geo
        // metadata at all); the bounds then come from scanning, never from reporting empty over a non-empty dataset.
        return boundsOfSurvivors(survivorsWithGeometry(predicate), predicate, options);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Answered from the per-file footer statistics gathered at open: the aggregated metadata box for the unfiltered
     * query, else the union of the surviving files' geometry boxes. A file without the geometry column adds nothing. No
     * file is re-read.
     */
    @Override
    public Optional<BoundingBox> estimatedBounds(Predicate predicate) {
        if (isUnfiltered(predicate) && aggregatedBounds.isPresent()) {
            return aggregatedBounds;
        }
        BoundsAccumulator extent = new BoundsAccumulator();
        for (int index : survivorsWithGeometry(predicate)) {
            Optional<BoundingBox> fileBox = footerStatsBox(index);
            if (fileBox.isEmpty()) {
                return Optional.empty();
            }
            extent.union(fileBox.orElseThrow());
        }
        return extent.snapshot();
    }

    /**
     * The files surviving {@code predicate}, without the files lacking the primary geometry column. Such a file holds
     * no geometry and adds nothing to the bounds of the dataset.
     */
    private List<Integer> survivorsWithGeometry(Predicate predicate) {
        List<Integer> survivors = new ArrayList<>();
        for (int index : pruneSurvivors(predicate)) {
            if (!lacksPrimaryGeometry(index)) {
                survivors.add(index);
            }
        }
        return survivors;
    }

    private boolean lacksPrimaryGeometry(int index) {
        Set<ColumnPath> missingPaths = union.shapeOf(index).missingPaths();
        return primaryGeometry.isPresent() && missingPaths.contains(primaryGeometry.orElseThrow());
    }

    /**
     * The file's geometry box from the footer statistics gathered at open, for the primary geometry column of the
     * fileset as resolved by the engine (see {@link GeometryColumns#primary}). No file is opened.
     */
    private Optional<BoundingBox> footerStatsBox(int index) {
        Map<ColumnPath, BoundingBox> footerBounds = partitionStats.get(index).geometryBounds();
        return primaryGeometry.map(footerBounds::get);
    }

    /**
     * The exact bounds of the {@code predicate}-matching rows across the survivor files, at most
     * {@code maxConcurrentFiles} files bounded at once, each folded into one shared accumulator. Before a file runs the
     * engine, its footer geometry box is tested against the bounds accumulated so far, and a file those bounds already
     * cover is skipped: a box already enclosed extends the extent by nothing. A file whose footer records no geometry
     * box always runs the engine. A failure in any file cancels the rest.
     */
    private Optional<BoundingBox> boundsOfSurvivors(List<Integer> survivors, Predicate predicate, ReadOptions options) {
        if (survivors.isEmpty()) {
            return Optional.empty();
        }
        BoundsAccumulator accumulator = new BoundsAccumulator();
        SurvivorFanOut.forEach(
                survivors.size(),
                dense -> foldOneFileBounds(survivors.get(dense), predicate, options, accumulator),
                maxConcurrentFiles());
        return accumulator.snapshot();
    }

    /**
     * Folds one survivor file's matching-row bounds into the shared accumulator. The predicate folds against the
     * partition constants and the null columns of the file, as its reads fold it; a file whose folded predicate is
     * always false contributes nothing. The folded predicate names columns of the file only, and the bounds need
     * nothing else: the file is bounded in its own schema. A file whose footer geometry box the accumulated bounds
     * already cover is skipped before the engine runs. Runs on a fan-out virtual thread, or on the calling thread when
     * there is a single survivor.
     */
    private void foldOneFileBounds(int index, Predicate predicate, ReadOptions options, BoundsAccumulator accumulator) {
        Predicate residual = residualFor(index, predicate);
        if (residual.equals(Predicate.ALWAYS_FALSE)) {
            return;
        }
        if (accumulatedBoundsCoverFooter(index, accumulator)) {
            return;
        }
        openFile(index).bounds(residual, options).ifPresent(accumulator::union);
    }

    /**
     * Whether the accumulated bounds already cover this file's footer geometry box, read from the same footer-derived
     * statistics the gather pass recorded per file - no file is opened. A file whose statistics record no box for the
     * bounded column is never reported as covered: an unknown extent might reach past the accumulated bounds, and
     * skipping it could lose rows.
     */
    private boolean accumulatedBoundsCoverFooter(int index, BoundsAccumulator accumulator) {
        Optional<BoundingBox> footerBox = footerStatsBox(index);
        return footerBox.isPresent() && accumulator.covers(footerBox.orElseThrow());
    }

    @Override
    @MustBeClosed
    public Stream<ParquetRecord> read(Predicate predicate, Projection projection, ReadOptions options) {
        return read(predicate, projection, Materializer.defaultRecord(), options);
    }

    /**
     * Reads the rows of the files surviving {@code predicate}, materialized through {@code materializer}, with any
     * projected synthetic column presented per file as a constant. Without a probe the survivors drain concurrently, up
     * to {@code maxConcurrentFiles} at once, each file opened by the producer that drains it (a single survivor is
     * opened and drained on the calling thread); a spatial-decimation probe pins the files to one thread, visited one
     * at a time in the order of their geometry boxes, each opened only when the previous one is drained, and a file
     * whose box the probe covers or stands in for is never opened. Either way a file's reader lives as long as its own
     * stream.
     */
    @Override
    @MustBeClosed
    public <T> Stream<T> read(
            Predicate predicate, Projection projection, Materializer<T> materializer, ReadOptions options) {
        requirePlainProjection(projection);
        List<Integer> survivors = pruneSurvivors(predicate);
        if (survivors.isEmpty()) {
            return Stream.empty();
        }
        Optional<SpatialReadProbe> probe = options.spatialReadProbe();
        if (probe.isPresent()) {
            return visitSequentially(
                    survivors,
                    probe.orElseThrow(),
                    predicate,
                    index -> readOneFile(index, predicate, projection, materializer, options));
        }
        return ConcurrentSurvivorReads.records(
                survivors.size(),
                dense -> readOneFileBatches(survivors.get(dense), predicate, projection, options),
                materializer,
                maxConcurrentFiles());
    }

    /**
     * The batch analogue of {@link #read(Predicate, Projection, Materializer, ReadOptions)}. With a probe the file
     * visit may drop a file substituted by the probe, and a batch stream has no place for that substitute: a
     * substituting probe is meant for the row read.
     */
    @Override
    @MustBeClosed
    public Stream<ParquetRecordBatch> readBatches(Predicate predicate, Projection projection, ReadOptions options) {
        requirePlainProjection(projection);
        List<Integer> survivors = pruneSurvivors(predicate);
        if (survivors.isEmpty()) {
            return Stream.empty();
        }
        Optional<SpatialReadProbe> probe = options.spatialReadProbe();
        if (probe.isPresent()) {
            return visitSequentially(
                    survivors,
                    probe.orElseThrow(),
                    predicate,
                    index -> readOneFileBatches(index, predicate, projection, options));
        }
        return ConcurrentSurvivorReads.batches(
                survivors.size(),
                dense -> readOneFileBatches(survivors.get(dense), predicate, projection, options),
                maxConcurrentFiles());
    }

    /**
     * Rejects a projection read differently by the files of a non-uniform dataset. Such a dataset presents a file
     * through a produce set built from the projected names alone. A rename, a constant, a null or a row position column
     * would apply to some files and not to others, and an unknown name would fail in some files only. A uniform dataset
     * reads the projection as given in each file.
     *
     * @throws ParquetSchemaException for a column other than a physical column read under its own name, or for names
     *     unknown to the schema of the dataset
     */
    private void requirePlainProjection(Projection projection) {
        if (union.uniform() || !(projection instanceof Projection.Of(SequencedSet<Projection.Column> columns))) {
            return;
        }
        for (Projection.Column column : columns) {
            requirePlainColumn(column);
        }
        requireKnownNames(columns);
    }

    private static void requirePlainColumn(Projection.Column column) {
        boolean plain =
                column instanceof Projection.Column.Physical(ColumnPath name, ColumnPath source) && name.equals(source);
        if (!plain) {
            String message = "projection column '%s' is not a plain column: the files of this dataset differ in their"
                    + " columns, and a projection selects them by name only";
            throw new ParquetSchemaException(message.formatted(column.name().dot()));
        }
    }

    private void requireKnownNames(SequencedSet<Projection.Column> columns) {
        List<String> unknown = new ArrayList<>();
        for (Projection.Column column : columns) {
            if (augmentedSchema.find(column.name()).isEmpty()) {
                unknown.add(column.name().dot());
            }
        }
        if (!unknown.isEmpty()) {
            Collections.sort(unknown);
            throw new ParquetSchemaException("projection references unknown column(s): " + String.join(", ", unknown));
        }
    }

    /**
     * Visits the survivors one at a time in the order of their footer geometry boxes, opening each file's stream only
     * when the previous one is drained and skipping a file whose whole box {@code probe} reports as already painted or
     * stands in for with a substitute of its own. {@code readOneFile} yields one survivor's stream; the sequential
     * concatenation calls it only after the previous file ended, and the gate is consulted right before that call, by
     * which point the probe has seen the previous file's paint.
     */
    @MustBeClosed
    private <S> Stream<S> visitSequentially(
            List<Integer> survivors, SpatialReadProbe probe, Predicate predicate, IntFunction<Stream<S>> readOneFile) {
        SpatialFileVisit.Acceptance acceptance = fileAcceptance(predicate);
        SpatialFileVisit visit = SpatialFileVisit.plan(survivors, this::footerStatsBox, probe, acceptance);
        List<Integer> order = visit.order();
        return ConcurrentSurvivorReads.sequential(order.size(), dense -> {
            int index = order.get(dense);
            if (visit.skips(index)) {
                return Stream.empty();
            }
            return readOneFile.apply(index);
        });
    }

    /**
     * Proves a file inside {@code predicate} from its footer box alone: the normalized predicate, before any covering
     * rewrite, accepts the box for the primary geometry column. Without a geometry column no file is accepted, and a
     * predicate on a partition column, which the per-file query folds later, is an attribute comparison that acceptance
     * answers false for.
     */
    private SpatialFileVisit.Acceptance fileAcceptance(Predicate predicate) {
        if (primaryGeometry.isEmpty()) {
            return box -> false;
        }
        Predicate normalized = PredicateNormalizer.normalize(predicate);
        ColumnPath geometry = primaryGeometry.orElseThrow();
        return box ->
                UnitAcceptance.accepts(normalized, geometry, Bbox.of2d(box.xmin(), box.ymin(), box.xmax(), box.ymax()));
    }

    @MustBeClosed
    private <T> Stream<T> readOneFile(
            int index, Predicate predicate, Projection projection, Materializer<T> materializer, ReadOptions options) {
        Query query = oneFileQuery(index, predicate, projection);
        if (query == null) {
            return Stream.empty();
        }
        return openFile(index).read(query, materializer, options);
    }

    @MustBeClosed
    private Stream<ParquetRecordBatch> readOneFileBatches(
            int index, Predicate predicate, Projection projection, ReadOptions options) {
        Query query = oneFileQuery(index, predicate, projection);
        if (query == null) {
            return Stream.empty();
        }
        return openFile(index).readBatches(query, options);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A file whose folded predicate is always true contributes the record count the gather pass recorded for it - no
     * file is opened. The files with a real residual predicate are counted at most {@code maxConcurrentFiles} at a
     * time, each opened by its own task; a single file to count is opened on the calling thread.
     */
    @Override
    public long count(Predicate predicate, ReadOptions options) {
        long recorded = 0L;
        List<FileToCount> needRead = new ArrayList<>();
        for (int index : pruneSurvivors(predicate)) {
            Predicate residual = residualFor(index, predicate);
            if (residual.equals(Predicate.ALWAYS_TRUE)) {
                recorded += partitionStats.get(index).recordCount();
            } else if (!residual.equals(Predicate.ALWAYS_FALSE)) {
                needRead.add(new FileToCount(index, residual));
            }
        }
        if (needRead.isEmpty()) {
            return recorded;
        }
        long counted = SurvivorFanOut.sum(
                needRead.size(), dense -> countOneFile(needRead.get(dense), options), maxConcurrentFiles());
        return recorded + counted;
    }

    /** A survivor whose count needs a read, with the predicate left over after folding that file's constants. */
    private record FileToCount(int index, Predicate residual) {}

    private long countOneFile(FileToCount file, ReadOptions options) {
        return openFile(file.index()).count(file.residual(), options);
    }

    private int maxConcurrentFiles() {
        return openOptions.runtime().maxConcurrentFiles();
    }

    /**
     * The one-file {@link Query} for the file at {@code index}: the predicate folded against this file's synthetic
     * constants, and the projection presented in the dataset schema. Returns null when the folded predicate is always
     * false (the file is skipped).
     *
     * <p>A file holding the columns of the dataset with their types, read without projected synthetic columns, reads
     * the projection as given. This is the case of each file of a uniform dataset. Other files read through the produce
     * set of {@link #produceSet}. That set follows the order of the dataset schema. A file read without reshaping keeps
     * the order of its own columns: when that order differs from the dataset order, the query selects the columns in
     * the dataset order.
     */
    private Query oneFileQuery(int index, Predicate predicate, Projection projection) {
        Predicate residual = residualFor(index, predicate);
        if (residual.equals(Predicate.ALWAYS_FALSE)) {
            return null;
        }
        return fileQuery(index, residual, projection);
    }

    /** The one-file {@link Query} of {@link #oneFileQuery}, given the folded predicate of the file. */
    private Query fileQuery(int index, Predicate residual, Projection projection) {
        FileShape shape = union.shapeOf(index);
        Projection fileProjection = fileProjection(index, shape, projection);
        if (shape.inUnionOrder() || reshapes(fileProjection)) {
            return Query.of(residual, fileProjection);
        }
        return Query.builder(residual, fileProjection)
                .outputColumns(datasetColumns(projection))
                .build();
    }

    /** The projection of a read of the file at {@code index}: the projection as given, or a produce set. */
    private Projection fileProjection(int index, FileShape shape, Projection projection) {
        if (!projectsSyntheticColumns(projection) && holdsDatasetColumns(shape)) {
            return projection;
        }
        return Projection.of(produceSet(shape, projection, partitionConstants(index)));
    }

    /** Whether {@code projection} selects a synthetic (path-only) partition column. */
    private boolean projectsSyntheticColumns(Projection projection) {
        Optional<Set<ColumnPath>> names = projectedNames(projection);
        for (SchemaNode.Primitive leaf : syntheticLeaves) {
            if (isProjected(ColumnPath.of(leaf.name()), names)) {
                return true;
            }
        }
        return false;
    }

    private static boolean reshapes(Projection fileProjection) {
        return fileProjection instanceof Projection.Of of && of.needsShaping();
    }

    /** The top-level columns of the dataset schema selected by {@code projection}, in the order of that schema. */
    private List<ColumnPath> datasetColumns(Projection projection) {
        Optional<Set<ColumnPath>> names = projectedNames(projection);
        List<ColumnPath> columns = new ArrayList<>();
        for (SchemaNode node : union.schema().root().children()) {
            ColumnPath column = ColumnPath.of(node.name());
            if (names.isEmpty() || selectsAny(names.get(), column)) {
                columns.add(column);
            }
        }
        return columns;
    }

    private static boolean selectsAny(Set<ColumnPath> names, ColumnPath column) {
        for (ColumnPath projected : names) {
            if (projected.isAtOrBelow(column)) {
                return true;
            }
        }
        return false;
    }

    /** Whether a file holds each column of the dataset schema, with the type of the dataset. */
    private boolean holdsDatasetColumns(FileShape shape) {
        if (union.uniform()) {
            return true;
        }
        for (ColumnShape column : shape.columns()) {
            if (!(column instanceof ColumnShape.Present)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The produce set presenting one file in the dataset schema, column by column in the order of that schema. A
     * projected column held by the file passes through, leaf by leaf. A narrower number is widened to the type of the
     * dataset. A column missing from the file reads as null, with its type narrowed to the projected paths, unless the
     * path of the file gives it a value. The projected synthetic partition columns follow, each the constant of the
     * file or null.
     */
    private SequencedSet<Projection.Column> produceSet(
            FileShape shape, Projection projection, Map<ColumnPath, Value> constants) {
        Optional<Set<ColumnPath>> names = projectedNames(projection);
        Map<String, List<ColumnPath>> leavesByColumn = presentedLeavesByColumn(shape.fileSchema(), names);
        SequencedSet<Projection.Column> columns = new LinkedHashSet<>();
        for (ColumnShape column : shape.columns()) {
            switch (column) {
                case ColumnShape.Present(String columnName) -> addPassThroughs(leavesByColumn.get(columnName), columns);
                case ColumnShape.Widened(String columnName, PrimitiveKind target) ->
                    addPromoted(ColumnPath.of(columnName), target, names, columns);
                case ColumnShape.Missing(String columnName, SchemaNode type) ->
                    addMissing(ColumnPath.of(columnName), type, constants, names, columns);
            }
        }
        for (SchemaNode.Primitive leaf : syntheticLeaves) {
            addMissing(ColumnPath.of(leaf.name()), leaf, constants, names, columns);
        }
        return columns;
    }

    /**
     * The physical leaf columns of a file presented for the projected names, grouped by top-level column. A projected
     * name selects the leaves at or below it: a group name such as {@code names} selects {@code names.primary} and the
     * other leaves of the group.
     */
    private static Map<String, List<ColumnPath>> presentedLeavesByColumn(
            ParquetSchema fileSchema, Optional<Set<ColumnPath>> names) {
        Map<String, List<ColumnPath>> leavesByColumn = new HashMap<>();
        for (ColumnPath leaf : fileSchema.leafColumns()) {
            if (names.isEmpty() || isAtOrBelowAny(leaf, names.get())) {
                leavesByColumn
                        .computeIfAbsent(leaf.part(0), unused -> new ArrayList<>())
                        .add(leaf);
            }
        }
        return leavesByColumn;
    }

    private static void addPassThroughs(List<ColumnPath> leaves, SequencedSet<Projection.Column> columns) {
        if (leaves == null) {
            return;
        }
        for (ColumnPath leaf : leaves) {
            columns.add(new Projection.Column.Physical(leaf, leaf));
        }
    }

    private static void addPromoted(
            ColumnPath column,
            PrimitiveKind target,
            Optional<Set<ColumnPath>> names,
            SequencedSet<Projection.Column> columns) {
        if (isProjected(column, names)) {
            columns.add(new Projection.Column.Promoted(column, column, target));
        }
    }

    /**
     * Adds a column without data in the file. It reads as the constant of the file when there is one, else as nulls.
     */
    private void addMissing(
            ColumnPath column,
            SchemaNode type,
            Map<ColumnPath, Value> constants,
            Optional<Set<ColumnPath>> names,
            SequencedSet<Projection.Column> columns) {
        Value constant = constants.get(column);
        if (constant == null) {
            addAbsent(column, type, names, columns);
        } else if (isProjected(column, names)) {
            columns.add(new Projection.Column.Constant(column, constant));
        }
    }

    private void addAbsent(
            ColumnPath column,
            SchemaNode type,
            Optional<Set<ColumnPath>> names,
            SequencedSet<Projection.Column> columns) {
        Optional<SchemaNode> projectedType = projectedType(column, type, names);
        projectedType.ifPresent(node -> columns.add(new Projection.Column.Absent(column, node)));
    }

    /**
     * The type of a top-level column narrowed to the projected paths at or below it, or empty when the projection
     * selects nothing of it.
     */
    private Optional<SchemaNode> projectedType(ColumnPath column, SchemaNode type, Optional<Set<ColumnPath>> names) {
        if (isProjected(column, names)) {
            return Optional.of(type);
        }
        Set<ColumnPath> below = new HashSet<>();
        for (ColumnPath projected : names.orElseThrow()) {
            if (projected.isAtOrBelow(column)) {
                below.add(projected);
            }
        }
        if (below.isEmpty()) {
            return Optional.empty();
        }
        ParquetSchema narrowed = union.schema().project(below);
        return narrowed.find(column);
    }

    /** Whether the projection selects the whole of a top-level column. */
    private static boolean isProjected(ColumnPath column, Optional<Set<ColumnPath>> names) {
        return names.isEmpty() || names.get().contains(column);
    }

    private static boolean isAtOrBelowAny(ColumnPath leaf, Set<ColumnPath> names) {
        for (ColumnPath projected : names) {
            if (leaf.isAtOrBelow(projected)) {
                return true;
            }
        }
        return false;
    }

    /** The projected column names, or empty for {@link Projection#ALL} (which presents every column). */
    private static Optional<Set<ColumnPath>> projectedNames(Projection projection) {
        return switch (projection) {
            case Projection.All _ -> Optional.empty();
            case Projection.Of(SequencedSet<Projection.Column> columns) -> {
                Set<ColumnPath> names = new LinkedHashSet<>();
                for (Projection.Column column : columns) {
                    names.add(column.name());
                }
                yield Optional.of(names);
            }
        };
    }

    /**
     * The predicate left for the file at {@code index}, after folding in its partition constants and its null columns.
     * A column missing from the file holds only nulls, unless the path of the file gives it a value.
     */
    private Predicate residualFor(int index, Predicate predicate) {
        Map<ColumnPath, Value> constants = partitionConstants(index);
        Set<ColumnPath> nulls = nullColumns(index, constants);
        return ConstantFolding.fold(predicate, constants, nulls);
    }

    /** The partition constants of the file at {@code index} (see {@link HivePartitioning#constantMap}). */
    private Map<ColumnPath, Value> partitionConstants(int index) {
        Set<ColumnPath> missing = union.shapeOf(index).missingPaths();
        return partitioning.constantMap(perFilePartitions.get(index), missing);
    }

    /**
     * The paths holding only nulls in the file at {@code index}: its null partition columns, and its missing columns
     * without a partition constant.
     */
    private Set<ColumnPath> nullColumns(int index, Map<ColumnPath, Value> constants) {
        Set<ColumnPath> partitionNulls = partitioning.nullColumns(perFilePartitions.get(index));
        Set<ColumnPath> missing = missingWithoutConstant(index, constants);
        if (partitionNulls.isEmpty()) {
            return missing;
        }
        Set<ColumnPath> nulls = new HashSet<>(missing);
        nulls.addAll(partitionNulls);
        return nulls;
    }

    /** The paths missing from the file at {@code index}, without the key columns given a value by its path. */
    private Set<ColumnPath> missingWithoutConstant(int index, Map<ColumnPath, Value> constants) {
        Set<ColumnPath> missing = union.shapeOf(index).missingPaths();
        if (Collections.disjoint(missing, constants.keySet())) {
            return missing;
        }
        Set<ColumnPath> withoutConstant = new HashSet<>(missing);
        withoutConstant.removeAll(constants.keySet());
        return withoutConstant;
    }

    @Override
    public DatasetExplainPlan explain(Predicate predicate, Projection projection, ReadOptions options) {
        return buildExplain(predicate, projection, options, false);
    }

    @Override
    public DatasetExplainPlan explainAnalyze(Predicate predicate, Projection projection, ReadOptions options) {
        return buildExplain(predicate, projection, options, true);
    }

    private DatasetExplainPlan buildExplain(
            Predicate predicate, Projection projection, ReadOptions options, boolean analyze) {
        requirePlainProjection(projection);
        FilePruner pruner = FilePruner.of(predicate, schema());
        List<FileExplain> files = new ArrayList<>(partitionStats.size());
        for (int index = 0; index < partitionStats.size(); index++) {
            PruningDecision decision = pruner.evaluate(partitionStats.get(index));
            files.add(fileExplain(index, decision, predicate, projection, options, analyze));
        }
        return new DatasetExplainPlan(predicate, files, Totals.from(files));
    }

    private FileExplain fileExplain(
            int index,
            PruningDecision decision,
            Predicate predicate,
            Projection projection,
            ReadOptions options,
            boolean analyze) {
        String location = locations.get(index);
        OptionalLong recordCount = OptionalLong.of(partitionStats.get(index).recordCount());
        if (decision instanceof PruningDecision.Eliminated ruledOut) {
            return new FileExplain(location, Outcome.SKIP, ruledOut.reason(), recordCount, Optional.empty());
        }
        Predicate residual = residualFor(index, predicate);
        if (residual.equals(Predicate.ALWAYS_FALSE)) {
            String reason = foldedAwayReason(index, predicate);
            return new FileExplain(location, Outcome.SKIP, reason, recordCount, Optional.empty());
        }
        Query query = fileQuery(index, residual, projection);
        ParquetSource survivor = openFile(index);
        ExplainPlan plan = analyze ? survivor.explainAnalyze(query, options) : survivor.explain(query, options);
        return new FileExplain(location, Outcome.KEEP, "kept", recordCount, Optional.of(plan));
    }

    /**
     * Why no row of the file at {@code index} can match. The columns missing from the file are the reason when they
     * alone fold the predicate to false. Otherwise a partition value of the file excludes it.
     */
    private String foldedAwayReason(int index, Predicate predicate) {
        Set<ColumnPath> missingPaths = missingWithoutConstant(index, partitionConstants(index));
        Predicate overMissingColumns = ConstantFolding.fold(predicate, Map.of(), missingPaths);
        List<String> missing = missingColumnsNamedBy(predicate, missingPaths);
        if (!overMissingColumns.equals(Predicate.ALWAYS_FALSE) || missing.isEmpty()) {
            return "partition value excluded";
        }
        String quoted = "'" + String.join("', '", missing) + "'";
        if (missing.size() == 1) {
            return "column " + quoted + " is missing from the file";
        }
        return "columns " + quoted + " are missing from the file";
    }

    /** The top-level columns named by {@code predicate} with a path in {@code missingPaths}. */
    private static List<String> missingColumnsNamedBy(Predicate predicate, Set<ColumnPath> missingPaths) {
        Set<String> missing = new LinkedHashSet<>();
        for (ColumnPath column : Predicate.columns(predicate)) {
            if (missingPaths.contains(column)) {
                missing.add(column.part(0));
            }
        }
        return List.copyOf(missing);
    }

    /**
     * A {@link ParquetSource} over the one file at {@code index}: the retained parsed source for a one-file dataset,
     * else a fresh open over the catalog's shared byte source, whose footer comes from the shared footer-metadata cache
     * (a hit rebuilds nothing; a miss reads and parses the footer and the cache retains it under its own bound). The
     * source lives as long as the stream or task that it serves.
     */
    private ParquetSource openFile(int index) {
        if (singleFile != null) {
            return singleFile;
        }
        return ParquetSource.open(sources.get(index), openOptions);
    }

    private List<Integer> pruneSurvivors(Predicate predicate) {
        FilePruner pruner = FilePruner.of(predicate, schema());
        List<Integer> survivors = new ArrayList<>();
        for (int index = 0; index < partitionStats.size(); index++) {
            PruningDecision decision = pruner.evaluate(partitionStats.get(index));
            if (!(decision instanceof PruningDecision.Eliminated)) {
                survivors.add(index);
            }
        }
        return survivors;
    }

    private static boolean isUnfiltered(Predicate predicate) {
        return predicate instanceof Predicate.Always(boolean value) && value;
    }

    /**
     * The answer to an unfiltered bounds query: the planar enclosure of the primary column's declared bbox, spanning
     * the full longitude range when that bbox wraps the antimeridian. A declared bbox without an extent answers
     * nothing.
     */
    private static Optional<BoundingBox> declaredBounds(GeoParquetMetadata geo) {
        GeoColumn primary = geo.columns().get(geo.primaryColumn());
        if (primary == null) {
            return Optional.empty();
        }
        Optional<BoundingBox> withExtent = primary.bbox().filter(BoundingBox::hasExtent);
        return withExtent.map(BoundingBox::planarEnclosure);
    }
}
