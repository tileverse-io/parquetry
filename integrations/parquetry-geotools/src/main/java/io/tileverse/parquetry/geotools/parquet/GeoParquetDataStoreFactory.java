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
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Properties;

import org.geotools.api.data.DataStore;
import org.geotools.api.data.DataStoreFactorySpi;
import org.geotools.api.data.Parameter;

import io.tileverse.parquetry.catalog.CatalogCapabilities;
import io.tileverse.parquetry.catalog.CatalogOptions;
import io.tileverse.parquetry.catalog.DatasetCatalog;
import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.dataset.ParquetDataset;
import io.tileverse.parquetry.geotools.data.StorageParams;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.schema.ParquetSchemaException;
import io.tileverse.parquetry.schema.geo.geoparquet.SpatialCoveringOverrides;

/** Opens a read-only GeoParquet {@link DataStore} from a dataset URI. */
public final class GeoParquetDataStoreFactory implements DataStoreFactorySpi {

    private static final String DISABLED_SYS_PROP = "parquetry.geotools.geoparquet.disabled";

    // A required URI key named after the store type. Its presence is what tells DataStoreFinder this factory, and no
    // other, can open the parameters - no separate discriminator param is needed.
    public static final Param GEOPARQUET_URI =
            new Param("geoparquet", String.class, "URI of a GeoParquet file (or directory)", true);
    public static final Param NAMESPACE = new Param("namespace", String.class, "Feature type namespace", false);
    public static final Param FID = new Param(
            "fid",
            String.class,
            "The column holding the feature ids. All the layers of the store need it, with a value in all their files:"
                    + " a layer without it fails to open. Leave it empty when the layers use different columns: each layer"
                    + " then takes its column named 'id', or synthetic feature ids, with which Id filters are rejected.",
            false);
    public static final Param LAYER_GROUPING = new Param(
            "layer-grouping",
            String.class,
            "How the files of a folder or a glob become layers. 'merged': one layer with all the files, at any depth;"
                    + " the Hive partition keys are attributes. 'file': one layer per .parquet file at the top of the"
                    + " folder; subfolders are not read. 'partition': one layer per Hive partition (key=value folders),"
                    + " split at 'partition-depth'; a file outside such folders is a layer of its own."
                    + " Absent means 'merged'. A single file is always one layer.",
            false,
            null,
            // GeoServer's store edit page (ParamInfo) sorts the options list in place; it must be sortable
            Map.of(Parameter.OPTIONS, Arrays.asList("merged", "file", "partition")));
    public static final Param PARTITION_DEPTH = new Param(
            "partition-depth",
            Integer.class,
            "With layer-grouping 'partition': the number of partition levels, from the top, giving a layer each."
                    + " Absent splits on all levels: one layer per deepest partition. On theme=*/type=*/ folders, 1"
                    + " gives one layer per theme, with a 'type' attribute. 0 gives one layer per folder above the"
                    + " partitions.",
            false);
    public static final Param SPATIAL_COVERINGS = new Param(
            "spatial-coverings",
            String.class,
            "Optional trusted geometry-to-bbox mapping as JSON. Each geometry maps xmin, ymin, xmax and ymax to"
                    + " arrays of physical path segments; bounds must conservatively contain the geometry in its"
                    + " coordinate space. Example: {\"geometry\":{\"xmin\":[\"bbox\",\"xmin\"],"
                    + "\"ymin\":[\"bbox\",\"ymin\"],\"xmax\":[\"bbox\",\"xmax\"],"
                    + "\"ymax\":[\"bbox\",\"ymax\"]}}",
            false);

    private static final String PARQUET_EXTENSION = ".parquet";

    private static final String RECURSIVE_PARQUET_PATTERN = "**/*.parquet";

    private static final String TOP_LEVEL_PARQUET_PATTERN = "*.parquet";

    private static final String BRACKETS = "[]";

    private static final String BRACES = "{}";

    private static final String UNSUPPORTED_GLOB_CHARACTERS = "?[]{}";

    private static final String MERGED_HINT = "; to publish each file as its own layer, set 'layer-grouping' to 'file'";

    private static final String PARTITION_HINT =
            "; a deeper 'partition-depth', or a store with 'layer-grouping=file' at the folder of these files,"
                    + " publishes them as separate layers";

    // Deliberately "Parquet", not "GeoParquet": the store reads any Parquet file (geo is first class but optional),
    // and GeoServer resolves a saved store's factory by display name, where the deprecated DuckDB-based geoparquet
    // module already claims "GeoParquet".
    @Override
    public String getDisplayName() {
        return "Parquet";
    }

    @Override
    public String getDescription() {
        return "Read-only Parquet and GeoParquet files and directories on local, S3, Azure, GCS, or HTTP storage"
                + " (Parquetry engine)";
    }

    @Override
    public Param[] getParametersInfo() {
        return StorageParams.withStorageParams(
                GEOPARQUET_URI, NAMESPACE, FID, LAYER_GROUPING, PARTITION_DEPTH, SPATIAL_COVERINGS);
    }

    @Override
    public boolean canProcess(Map<String, ?> params) {
        try {
            return GEOPARQUET_URI.lookUp(params) != null;
        } catch (IOException _) {
            return false;
        }
    }

    @Override
    public boolean isAvailable() {
        return !Boolean.getBoolean(DISABLED_SYS_PROP);
    }

    @Override
    public DataStore createDataStore(Map<String, ?> params) throws IOException {
        LayerGrouping layers = LayerGrouping.parse((String) LAYER_GROUPING.lookUp(params));
        URI datasetUri = parseDatasetUri((String) GEOPARQUET_URI.lookUp(params), layers);
        OptionalInt partitionDepth = partitionDepth(params);
        String namespace = (String) NAMESPACE.lookUp(params);
        String fidColumn = (String) FID.lookUp(params);
        SpatialCoveringOverrides spatialCoverings =
                SpatialCoveringParameter.parse((String) SPATIAL_COVERINGS.lookUp(params));

        Properties storageProps = StorageParams.toProperties(params);
        DatasetCatalog catalog = openCatalog(datasetUri, layers, partitionDepth, storageProps, spatialCoverings);

        GeoParquetDataStore store = new GeoParquetDataStore(catalog);
        if (namespace != null) {
            store.setNamespaceURI(namespace);
        }
        if (fidColumn != null) {
            store.setFidColumn(fidColumn);
        }
        return store;
    }

    @Override
    public DataStore createNewDataStore(Map<String, ?> params) throws IOException {
        throw new UnsupportedOperationException("GeoParquet is read-only");
    }

    /**
     * How a directory URI maps to layers: one merged dataset over all files, one dataset per top-level file, or one
     * dataset per Hive partition.
     */
    enum LayerGrouping {
        MERGED,
        FILE,
        PARTITION;

        /** Parses the {@code layer-grouping} parameter value; absent or blank means {@link #MERGED}. */
        static LayerGrouping parse(String value) throws IOException {
            if (value == null || value.isBlank()) {
                return MERGED;
            }
            return switch (value.trim().toLowerCase(Locale.ROOT)) {
                case "merged" -> MERGED;
                case "file" -> FILE;
                case "partition" -> PARTITION;
                default ->
                    throw new IOException(
                            "unsupported layer-grouping value '" + value + "': use 'merged', 'file' or 'partition'");
            };
        }
    }

    /** Parses the store URI, with the pattern checks of {@code partition} mode when it applies. */
    private static URI parseDatasetUri(String uriText, LayerGrouping layerGrouping) throws IOException {
        if (layerGrouping == LayerGrouping.PARTITION) {
            return parsePartitionUri(uriText);
        }
        return URI.create(uriText);
    }

    /**
     * Parses a store URI of {@code partition} mode, where a pattern may use {@code *} and {@code **} only. Brackets and
     * braces are illegal in a URI path, and they are looked for in the text before parsing. A {@code ?} starts the
     * query of a URI. The query of a single-file URI is accepted here, brackets included, and ignored when a remote
     * file opens. A query on a directory or glob URI is rejected, because it is read as a {@code ?} pattern.
     *
     * <p>The listing matches the decoded pattern of a glob URI. An escaped {@code ?}, bracket or brace in that pattern
     * is rejected too, because the listing would read it as a pattern character.
     */
    static URI parsePartitionUri(String uriText) throws IOException {
        if (hasBracketOrBraceInPattern(uriText)) {
            throw unsupportedPartitionPattern(uriText);
        }
        URI uri = URI.create(uriText);
        if (isSingleFileUri(uri)) {
            return uri;
        }
        boolean hasQuery = uri.getRawQuery() != null;
        if (hasQuery || containsAnyOf(listingPattern(uri), UNSUPPORTED_GLOB_CHARACTERS)) {
            throw unsupportedPartitionPattern(uriText);
        }
        return uri;
    }

    // An IPv6 host literal such as http://[::1]/ is written in brackets: the check starts after the authority. A
    // bracket is legal in the query and in the fragment of a URI. A brace is legal in no part of it.
    private static boolean hasBracketOrBraceInPattern(String uriText) {
        int pathStart = pathStart(uriText);
        String path = uriText.substring(pathStart, pathEnd(uriText, pathStart));
        String pathAndAfter = uriText.substring(pathStart);
        return containsAnyOf(path, BRACKETS) || containsAnyOf(pathAndAfter, BRACES);
    }

    private static boolean containsAnyOf(String text, String characters) {
        return text.chars().anyMatch(character -> characters.indexOf(character) >= 0);
    }

    private static int pathStart(String uriText) {
        int authoritySeparator = uriText.indexOf("://");
        if (authoritySeparator < 0) {
            return 0;
        }
        int pathSlash = uriText.indexOf('/', authoritySeparator + "://".length());
        return pathSlash < 0 ? uriText.length() : pathSlash;
    }

    /** The index of the query or the fragment of the URI, or its length when it has neither. */
    private static int pathEnd(String uriText, int pathStart) {
        for (int index = pathStart; index < uriText.length(); index++) {
            char character = uriText.charAt(index);
            if (character == '?' || character == '#') {
                return index;
            }
        }
        return uriText.length();
    }

    private static IOException unsupportedPartitionPattern(String uriText) {
        return new IOException(
                "unsupported pattern in '" + uriText + "': layer-grouping=partition accepts '*' and '**' only");
    }

    /** Reads the {@code partition-depth} parameter; absent means all partition levels. */
    private static OptionalInt partitionDepth(Map<String, ?> params) throws IOException {
        Integer depth = lookUpPartitionDepth(params);
        if (depth == null) {
            return OptionalInt.empty();
        }
        if (depth < 0) {
            throw new IOException("partition-depth must not be negative: " + depth);
        }
        return OptionalInt.of(depth);
    }

    // The GeoTools parse failure does not name the parameter, and the store form shows only this message.
    private static Integer lookUpPartitionDepth(Map<String, ?> params) throws IOException {
        try {
            return (Integer) PARTITION_DEPTH.lookUp(params);
        } catch (IOException notAnInteger) {
            throw new IOException("partition-depth must be an integer: " + notAnInteger.getMessage(), notAnInteger);
        }
    }

    /**
     * Opens the catalog for the store's URI.
     *
     * <p>A single-file URI opens the object directly by key (a GET, with no directory listing), which lets a remote
     * store work over HTTP and with a GET-only credential. In {@code merged} and {@code file} modes it is one layer and
     * ignores the layer grouping. A directory or glob URI lists its container: {@code merged} resolves the matched
     * files into one dataset, {@code file} lists the top level only and publishes one dataset per file.
     * {@code partition} publishes one dataset per Hive partition, for a single file as for a listing. The groupings
     * merging several files into a layer add a hint to a schema failure (see {@link SchemaHintCatalog}).
     */
    private static DatasetCatalog openCatalog(
            URI datasetUri,
            LayerGrouping layerGrouping,
            OptionalInt partitionDepth,
            Properties storageProps,
            SpatialCoveringOverrides spatialCoverings) {
        CatalogOptions catalogOptions =
                CatalogOptions.builder().spatialCoverings(spatialCoverings).build();
        if (layerGrouping == LayerGrouping.PARTITION) {
            FileSource partitioned = partitionSource(datasetUri, storageProps);
            return new SchemaHintCatalog(
                    FilesetCatalog.openPerPartition(partitioned, partitionDepth, catalogOptions), PARTITION_HINT);
        }
        if (isSingleFileUri(datasetUri)) {
            FileSource object = FileSource.openObject(datasetUri, storageProps);
            return FilesetCatalog.open(object, catalogOptions);
        }
        if (layerGrouping == LayerGrouping.FILE) {
            URI container = listingContainer(datasetUri);
            FileSource topLevel = FileSource.open(container, TOP_LEVEL_PARQUET_PATTERN, storageProps);
            return FilesetCatalog.openPerFile(topLevel, catalogOptions);
        }
        FileSource merged = listingSource(datasetUri, storageProps);
        return new SchemaHintCatalog(FilesetCatalog.open(merged, catalogOptions), MERGED_HINT);
    }

    private static FileSource partitionSource(URI datasetUri, Properties storageProps) {
        if (isSingleFileUri(datasetUri)) {
            return FileSource.openObject(datasetUri, storageProps);
        }
        return listingSource(datasetUri, storageProps);
    }

    private static FileSource listingSource(URI datasetUri, Properties storageProps) {
        URI container = listingContainer(datasetUri);
        String pattern = listingPattern(datasetUri);
        return FileSource.open(container, pattern, storageProps);
    }

    /**
     * A catalog of layers merging several files, as the store presents it: a schema failure between the merged files is
     * reported with {@code hint}, a pointer to the store parameters for publishing these files as separate layers. The
     * failure reaches the user at first layer access, where nothing else points back to the grouping parameters. The
     * engine cannot name a GeoTools parameter, the store can.
     */
    private record SchemaHintCatalog(DatasetCatalog delegate, String hint) implements DatasetCatalog {

        @Override
        public CatalogCapabilities capabilities() {
            return delegate.capabilities();
        }

        @Override
        public List<String> datasets() {
            return delegate.datasets();
        }

        @Override
        public ParquetDataset dataset(String name) {
            try {
                return delegate.dataset(name);
            } catch (ParquetSchemaException mismatch) {
                throw new ParquetSchemaException(mismatch.getMessage() + hint, mismatch);
            }
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * Whether the URI names a single object to open directly, rather than a container to list. True when the path ends
     * in {@code .parquet} and holds no glob metacharacter - a plain file name like {@code .../place.parquet}. A glob
     * such as {@code .../*.parquet}, a recursive {@code .../}{@code **}{@code /*.parquet}, or a directory is listed
     * instead. A glob metacharacter counts as written in the URI: an escaped one, such as {@code %5B}, is part of the
     * file name.
     */
    static boolean isSingleFileUri(URI uri) {
        String path = uri.getPath();
        if (path == null) {
            return false;
        }
        return path.toLowerCase(Locale.ROOT).endsWith(PARQUET_EXTENSION) && !hasGlobCharacters(uri.getRawPath());
    }

    /**
     * The container to list for a directory or glob URI. A directory URI lists the directory itself, and a URI without
     * a path is returned as is. A glob URI lists the path up to the last {@code /} before the first glob character. The
     * container keeps the scheme and the authority of the URI as written, followed by that prefix of the raw path. A
     * decoded space or {@code %} would not parse again as a URI.
     */
    static URI listingContainer(URI uri) {
        String rawPath = uri.getRawPath();
        if (rawPath == null) {
            return uri;
        }
        int firstGlob = indexOfGlobCharacter(rawPath);
        if (firstGlob < 0) {
            return uri;
        }
        String rawPrefix = rawPath.substring(0, containerLength(rawPath, firstGlob));
        return URI.create(textBeforePath(uri, rawPath) + rawPrefix);
    }

    /**
     * The pattern to list below {@link #listingContainer}. A directory URI, or a URI without a path, matches the
     * {@code .parquet} files at any depth, the top level included. A glob URI keeps the part of its path after the
     * container, used as given. The pattern is percent-decoded because the listing matches it against decoded file
     * names.
     */
    static String listingPattern(URI uri) {
        String path = uri.getPath();
        if (path == null || !hasGlobCharacters(uri.getRawPath())) {
            return RECURSIVE_PARQUET_PATTERN;
        }
        String containerPath = listingContainer(uri).getPath();
        return path.substring(containerPath.length());
    }

    /** The text of {@code uri} before its raw path: the scheme and the authority, as written. */
    private static String textBeforePath(URI uri, String rawPath) {
        String text = uri.toString();
        int pathEnd = text.length() - textAfterPath(uri).length();
        return text.substring(0, pathEnd - rawPath.length());
    }

    private static String textAfterPath(URI uri) {
        String query = uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery();
        String fragment = uri.getRawFragment() == null ? "" : "#" + uri.getRawFragment();
        return query + fragment;
    }

    private static int containerLength(String path, int firstGlob) {
        return path.lastIndexOf('/', firstGlob) + 1;
    }

    private static boolean hasGlobCharacters(String path) {
        return indexOfGlobCharacter(path) >= 0;
    }

    private static int indexOfGlobCharacter(String path) {
        if (path == null) {
            return -1;
        }
        for (int index = 0; index < path.length(); index++) {
            if ("*?{}[]".indexOf(path.charAt(index)) >= 0) {
                return index;
            }
        }
        return -1;
    }
}
