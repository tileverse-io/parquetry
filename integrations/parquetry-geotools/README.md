# parquetry-geotools

A read-only GeoTools `DataStore` for GeoParquet, backed by the parquetry dataset
catalog. It serves a GeoParquet file (local, S3, Azure, GCS, or HTTP) as GeoTools
`SimpleFeature`s, pushing spatial and attribute filtering, column projection, a
feature cap, and counting down into the parquetry read path.

## Store family

This module registers three read-only DataStore factories, each selected by its
own required URI parameter:

| Store | Param key | Opens |
|-------|-----------|-------|
| **GeoParquet** | `geoparquet` | a GeoParquet file or a directory of them |
| **STAC GeoParquet** | `geoparquet-stac` | a STAC `catalog.json` or a stac-geoparquet item table (`*.parquet`), auto-detected by extension |
| **Apache Iceberg** | `iceberg` | a single Iceberg table directory or a whole warehouse root, auto-detected |

The rest of this document covers the **GeoParquet** store; the other two share
its query pushdown, cloud-storage and feature-id behavior over their own catalog
source.

## What it does

- Registers a `DataStoreFactorySpi` (`GeoParquetDataStoreFactory`,
  `DataStoreFinder`-discoverable) that opens a GeoParquet URI as a read-only
  `ContentDataStore`.
- Maps the GeoParquet schema to a `SimpleFeatureType` (`GeoParquetSchemaMapper`):
  the primary geometry column becomes the default geometry, other leaves become
  attributes, structs flatten to dotted names, and the CRS resolves EPSG-first
  from the GeoParquet metadata (`ProjJsonCrsConverter`, defaulting to
  `OGC:CRS84`).
- Decodes WKB geometries to JTS through `parquetry-core`'s `JtsMaterializer`.
- Pushes query work down (see below) rather than scanning every row and column.

## Connection parameters

`GeoParquetDataStoreFactory` (display name **GeoParquet**) exposes:

| Param        | Required | Meaning |
|--------------|----------|---------|
| `geoparquet` | yes      | URI of a GeoParquet file (local path, `s3://`, `gs://`, `https://`, ... per the tileverse storage backends). Its presence is what selects this factory. |
| `namespace`  | no       | Feature type namespace |
| `fid`       | no       | Column to use as the feature id (see [Feature ids](#feature-ids)) |
| `layer-grouping` | no  | For a directory URI: `merged` (default) reads all files as one layer; `file` publishes each top-level `.parquet` file as its own layer; `partition` publishes one layer per Hive partition (see [Directories and layers](#directories-and-layers)) |

```java
Map<String, Object> params = Map.of("geoparquet", "s3://bucket/roads.parquet");
DataStore store = DataStoreFinder.getDataStore(params);
SimpleFeatureSource roads = store.getFeatureSource(store.getTypeNames()[0]);
```

## Directories and layers

A directory (or glob) URI resolves through the `layer-grouping` parameter:

- `merged` (default) - the matched files, at any depth, form one layer. A
  Hive-partitioned tree is one layer too.
- `file` - each top-level `.parquet` file in the directory is its own layer,
  named by its file name without the extension (e.g. a directory of Natural
  Earth themes, one file per theme). The listing
  never recurses and drops any glob in the URI. A Hive-partitioned tree has no
  top-level files and fails with "no files found".
- `partition` - each Hive partition is its own layer.

In `partition` mode, the `partition-depth` parameter sets how many partition
levels to split on:

- absent - all levels. In an Overture Maps release,
  `theme=buildings/type=building/` is the layer
  `theme_buildings_type_building`.
- `N` - the first `N` levels. With `partition-depth=1`, `theme=buildings/`
  is the layer `theme_buildings`, and the files of its `type=` folders merge
  into it.
- `0` - no level. The partitioned files below the same folder form one layer,
  named after that folder.

The `merged` and `file` groupings ignore a valid `partition-depth`. A
negative or non-numeric value is rejected in each grouping.

Layer names follow the GeoTools community GeoParquet store:

- Partition layers are named after their `key=value` folders.
- The layer at depth 0 is named after the last folder above the first
  `key=value` folder.
- Plain files are named after their file name without `.parquet`. File names
  are never partitions: `a=1.parquet` is the layer `a_1`.

The name is then turned into a valid XML name:

- Characters other than letters, digits, `_`, `.` and `-` become `_`.
- Runs of `_` and `-` collapse into one `_`.
- A name that does not start with a letter or `_` gets a leading `_`.
- A trailing `_` is dropped, unless it is the whole name.
- An empty name becomes `_`.

Folder names are taken as written in the storage, not URL-decoded. The
escaping of the store URI is not part of a name: with `partition-depth=0`,
the folder `my data`, written `my%20data` in the URI, gives the layer
`my_data`.

| Case | Path | Layer name |
|---|---|---|
| all levels | `theme=buildings/type=building/` | `theme_buildings_type_building` |
| depth 1 | `theme=buildings/` | `theme_buildings` |
| depth 0 under `.../2025-03-19.0/` | all partitioned files | `_2025_03_19.0` |
| hyphen in a value | `region=us-west-2/` | `region_us_west_2` |
| numeric values | `year=2023/month=01/` | `year_2023_month_01` |
| plain file | `ne_110m-admin_0.parquet` | `ne_110m_admin_0` |
| plain file in a folder | `roads/part-0.parquet` | `part_0` |

A plain file in a partitioned tree, outside any `key=value` folder, is its own
layer.

The Hive keys of a layer are columns of its features. A `key=value` folder
above the store URI counts too: its key is a column in all three groupings,
and part of the layer name in `partition` mode. A filter on a key below the
grouping depth skips the files whose folder value cannot match.

In `partition` mode the URI can name:

- a single file: one layer, opened without a listing, named by the rule above.
- a directory: its `.parquet` files at any depth.
- a glob with `*` and `**`, such as
  `s3://bucket/release/theme=*/**/*.parquet`. The listing starts at the last
  `/` before the first `*`. The rest of the path is the pattern, used as
  given: `**/*` matches all files, not only `.parquet` files.

In `partition` mode, the other glob characters (`?`, `[`, `]`, `{`, `}`) are
rejected in the path. A query string is ignored on the single-file URI
of a remote store, and rejected on a directory or glob URI.

The store lists the layers once, when it opens. Files added later appear when
the store is reopened.

A single-file URI is always one layer.

### Columns of a layer

The files of a layer can have different columns. The layer has the union of
their top-level columns, matched by exact name.

- Features read null for the columns missing from their file.
- INT32 with INT64 gives an INT64 attribute, and FLOAT with DOUBLE gives a
  DOUBLE attribute. This holds for plain numbers only: dates, decimals, times
  and unsigned integers never widen.
- Any other type difference fails the layer at its first use. The message
  names the column, the two types and one file of each. The store adds a
  hint: `layer-grouping=file` in `merged` mode. In `partition` mode, a
  deeper `partition-depth`, or a store with `layer-grouping=file` at the
  folder of these files.
- The files must agree on the primary geometry column, and on the CRS, the
  encoding and the edges of each geometry column. If they disagree, the first
  use fails in the same way. Files without the geometry column are exempt,
  and add nothing to the bounds of the layer.
- A path-only Hive key missing from the path of a file, or set to
  `__HIVE_DEFAULT_PARTITION__`, reads as null.
- A Hive key that is also a column of some files takes the type of that
  column. Files without the column take the value from their path, parsed as
  that type. This works for boolean, integer, float, double, date and string
  columns. Other types, such as a decimal, fail at the first use.
- A configured `fid` column must have a value in all the files. An `id`
  column without a value in some files gives synthetic ids (see
  [Feature ids](#feature-ids)).

DuckDB reads such files with `read_parquet(..., union_by_name = true)`. The
store differs on these points:

- Names match exactly, case included.
- A type difference other than the two widenings fails. DuckDB falls back to
  a wider type, such as text.
- Structs are not merged field by field. Two structs of one name need the
  same fields.
- A geometry column has one CRS. DuckDB reads files whose CRS differ.
- A Hive key that is also a column of the files takes the type and the
  values of that column. DuckDB takes the value and the type of the path:
  `month=01` over an integer column reads as the text `01`.
- Path-only Hive keys follow the files' columns in path order. DuckDB sorts
  them by name.
- A path value such as `1.5` makes a double column. DuckDB makes it text.

## Cloud storage

The S3, Azure and GCS backends are not dependencies of this module. Add
`io.tileverse.storage:tileverse-storage-all`, or `tileverse-storage-s3` / `-azure` / `-gcs` alone, to the
application; `parquetry-dependencies` manages the version. Local files and HTTP work without them, and the
store's parameter list shows the backends present.

Reading from S3, Azure, GCS, or HTTP is configured through the tileverse
`storage.*` parameters. The provider is auto-detected from the URI scheme; set
`storage.provider` to force it. Each backend has its own key family:

| Family             | Examples |
|--------------------|----------|
| `storage.s3.*`     | `storage.s3.region`, `storage.s3.aws-access-key-id`, `storage.s3.aws-secret-access-key`, `storage.s3.anonymous` |
| `storage.azure.*`  | `storage.azure.account-key`, `storage.azure.sas-token`, `storage.azure.connection-string` |
| `storage.gcs.*`    | `storage.gcs.project-id`, `storage.gcs.default-credentials-chain` |
| `storage.http.*`   | `storage.http.username`, `storage.http.password`, `storage.http.bearer-token`, `storage.http.api-key` |
| `storage.caching.enabled` | caches remote byte ranges in memory, on by default; `false` turns it off. Local files have no byte-range cache |

```java
Map<String, Object> params = Map.of(
        "geoparquet", "s3://bucket/roads.parquet",
        "storage.s3.region", "eu-central-1");
DataStore store = DataStoreFinder.getDataStore(params);
```

Secret parameters (keys, tokens, passwords) are masked in the GeoServer store
form. See the `parquetry-geoserver` module for the provider-driven edit panel.

## Scalar bindings

| Parquet column | Java binding |
| --- | --- |
| BOOLEAN, INT32, INT64, FLOAT, DOUBLE | `Boolean`, `Integer`, `Long`, `Float`, `Double` |
| INT32 `DATE` | `LocalDate` |
| INT64 `TIMESTAMP`, UTC-adjusted / zone-less | `Instant` / `LocalDateTime` |
| INT32 or INT64 `TIME` | `LocalTime` |
| INT32, INT64, or fixed-length `DECIMAL` | `BigDecimal` at the column scale |
| BYTE_ARRAY string / other | `String` / `byte[]` |
| fixed-length `UUID` / other | `UUID` / `byte[]` |

A zone-less value is UTC wall-clock time everywhere: a `LocalDateTime` attribute
compares against an `Instant` literal at UTC, and a filter literal without an
offset is read at UTC. The store registers a GeoTools converter for the
java.time bindings, which makes `Date`, ISO-8601 text, and OGC temporal
literals usable in filters and lets GeoTools evaluate a residual filter on
such an attribute in memory (at millisecond precision; the pushed path keeps
the column's precision).

On export the GeoParquet exporter writes a `LocalTime` attribute as an INT64
`TIME` column at microseconds and a `BigDecimal` attribute as a plain `DOUBLE`,
because a bare `BigDecimal` binding declares no precision and no scale, and a
DECIMAL leaf requires both.

## Query pushdown

`GeoParquetFeatureSource` translates a GeoTools `Query` (`QueryTranslator`,
`FilterToPredicate`) into a parquetry `Predicate` pushed into the read, a residual
`Filter` GeoTools applies on the materialized features, and a `Projection`:

- **Spatial filters** push exactly. A `BBOX` lowers to a bounding-box
  intersection; `Intersects` / `Contains` / `Within` / `Crosses` / `Overlaps` /
  `Touches` / `Disjoint` / `Equals` / `DWithin` push as exact JTS geometry tests
  with sound bounding-box pruning (`parquetry-core`'s `JtsGeometryFilter`). A
  renderer's multi-bbox cross-dateline filter (`OR(BBOX, BBOX)`) pushes as a
  disjunction and prunes each box independently, never scanning the region
  between them. A spatial literal whose CRS differs from the dataset's native CRS
  is rejected.
- **Attribute filters** push comparisons, `BETWEEN`, `IS NULL`, and
  `AND` / `OR` / `NOT` on every scalar binding: numbers, strings, booleans,
  uuids (equality), `BigDecimal`, `LocalDate`, `Instant`, `LocalDateTime`,
  `LocalTime`, and `byte[]` (equality). A temporal literal finer than the
  column's unit, a text comparison ignoring the case (`matchCase="false"`), and
  anything not pushable (`LIKE`, functions other than `mapGet`) become the
  residual filter. An equality on a `byte[]` attribute pushes as a comparison
  of the bytes' content, where GeoTools' own in-memory evaluation reads an
  array attribute as multi-valued and applies the filter's match action byte
  by byte, matching under the default `ANY` as soon as one byte is shared: a
  `byte[]` equality left to the residual filter therefore answers more loosely
  than the pushed one.
- **Map lookups** push the part of the filter that parquetry can test on the
  columns of the map. `mapGet(tags, 'highway') = 'motorway'` keeps the rows with
  the key `highway` and the value `motorway` in their map, and the residual filter
  checks that the two belong together. An `IN` list pushes the same way.
  `IS NOT NULL`, the ordered comparisons, `BETWEEN`, and an equality with a
  number push the test of the key alone. `<>` and `IS NULL` accept the rows
  without the key and are left to the residual filter, like a lookup in a map
  whose keys are not text.
- **Temporal filters** (`AFTER`, `BEFORE`, `DURING`, `TEQUALS`, `BEGINS`,
  `ENDS`, `ANYINTERACTS`, and the other OGC temporal operators) push on a
  timestamp attribute, reduced to comparisons against the instant or the
  period bounds exactly as GeoTools evaluates them. GeoTools' own in-memory
  evaluation of a temporal operator compares at millisecond precision, while
  the pushed predicate compares at the column's precision: a filter on a
  nanosecond or microsecond timestamp column can therefore answer differently
  in memory than pushed.
- **Projection** (`canRetype`): only the requested attributes plus any the
  residual filter needs are decoded; the columnar read never materializes columns
  a query does not use.
- **Feature cap** (`canLimit`): `maxFeatures` stops the lazy read early.
- **Count** (`getCount`): a fully pushable filter counts through
  `GeoParquetDataset.count(predicate)` (statistics-based, no record materialization);
  a query with a residual falls back to iterating.

The pushed predicate is always a sound necessary condition of the full filter,
and the residual catches anything it over-accepts. Results therefore match an
unfiltered scan exactly.

## Spatial decimation (ScreenMap)

At overview zoom the renderer attaches a `ScreenMap` to the query under
`Hints.SCREENMAP`: once a feature paints an output pixel, later features in that
pixel are redundant. `GeoParquetFeatureSource` reads the hint and, when the query
pushes down fully (no residual filter remains), builds a `ScreenMapReadProbe` and
attaches it to the read. The probe rides the read down three levels and drops
already-covered units by bounding box, without decoding their geometry:

- **File** - a file whose geometry bounds fall in painted pixels is never read;
  with a probe the multi-file read also visits files in spatial order, which lets
  painting accumulate coherently.
- **Row group** - a painted row group is skipped before its bytes are fetched.
- **Row** - a painted feature is dropped after the predicate test, before output.

The coarse levels (file, row group) consult the probe read-only and never paint;
only the per-row level records coverage, which keeps a painted region from
dropping the very features that should fill it. A read without the hint, or a
query that keeps a residual filter, reads with the default options unchanged.

The probe drops a redundant feature; it does not yet substitute a synthetic
pixel-sized representative for the first feature kept per cell (the renderer's own
`ScreenMap` still draws the kept feature at full resolution). Page-level skipping
and decimation counts in explain-analyze are deferred.

## Feature ids

Each feature needs an id. The store resolves it in this order:

1. The column named by the `fid` connection parameter, when set. It must be a
   non-geometry string or numeric column, or opening the store fails. When a
   file of the layer has no value for the column, the first use of the layer
   fails and names that file.
2. Otherwise a column literally named `id`, when it is usable and has a value
   in all the files of the layer.
3. Otherwise a synthetic per-read sequence number.

When a feature id column resolves, that column's value is the feature id, and
`Id` filters work (GeoTools applies them on the materialized features). When it
does not (case 3), the synthetic ids are not stable across reads. An `Id` filter
against them would match nothing useful, and is rejected rather than failing
silently. The feature id column is always decoded for id assignment even when a
query does not request it as an output attribute.

## Where it fits

```
GeoTools Query (filter, propertyNames, maxFeatures)
        |
        v
GeoParquetFeatureSource --QueryTranslator--> (Predicate, residual Filter, Projection)
        |
        v
FilesetCatalog (a DatasetCatalog) -> GeoParquetDataset.read(predicate, projection, JtsMaterializer)
        |
        v
Stream<SimpleFeature> -> FilteringFeatureReader(residual) -> ReTypeFeatureReader -> MaxFeatureReader
```

## Runtime requirement

`parquetry-core` is Java 25 bytecode compiled with `--enable-preview`. This module
therefore loads only on a **Java 25 JVM started with `--enable-preview`** (plus
the foreign-memory native-access flags parquetry uses). A Java 17
GeoTools / GeoServer cannot load it. The deployment target is GeoServer Cloud on
Java 25; the `parquetry-geoserver` module wires this store into GeoServer.
