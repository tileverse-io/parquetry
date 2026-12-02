# Multi-file datasets

You have a directory, a bucket prefix or a Hive-partitioned tree of Parquet files, and want to query them as one table. `parquetry-catalog` reads them as one dataset: one count, one stream of rows, and the files unable to match the filter left unopened. This guide reads a directory of two files, then shows remote files, partitions, files with different columns, and one dataset per file or per partition.

It needs `parquetry-catalog`, with the BOM imported as in [Getting started](../getting-started.md#add-the-dependency):

```xml
<dependency>
  <groupId>io.tileverse.parquetry</groupId>
  <artifactId>parquetry-catalog</artifactId>
</dependency>
```

`parquetry-catalog` uses Java 25 preview features: start the JVM with `--enable-preview`, as listed in [Getting started](../getting-started.md#requirements).

## Read a directory

The directory `cities` holds two files written as in [Write files](write.md), with an `id` and a `name` column. `part-0.parquet` holds Rosario and Montevideo, with the ids 1 and 2. `part-1.parquet` holds Asuncion and Santiago, with the ids 3 and 4. The program counts and prints the cities with an id of 3 or more:

```java
import static io.tileverse.parquetry.filter.Pred.col;

import io.tileverse.parquetry.catalog.CatalogOptions;
import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.data.ReadOptions;
import io.tileverse.parquetry.dataset.ParquetDataset;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.record.ParquetRecord;
import io.tileverse.parquetry.schema.ColumnPath;
import java.nio.file.Path;
import java.util.stream.Stream;

public class ReadDirectory {

    private static final ColumnPath NAME = ColumnPath.of("name");

    public static void main(String[] args) {
        Path directory = Path.of("cities");
        Predicate filter = col("id").gtEq(3L);

        try (FileSource files = FileSource.directory(directory, "*.parquet");
                FilesetCatalog catalog = FilesetCatalog.open(files, CatalogOptions.defaults())) {
            String name = catalog.datasets().getFirst();
            ParquetDataset dataset = catalog.dataset(name);
            long matching = dataset.count(filter, ReadOptions.DEFAULTS);
            System.out.println(name + ": " + matching + " matching rows");
            try (Stream<ParquetRecord> rows = dataset.read(filter, Projection.ALL, ReadOptions.DEFAULTS)) {
                rows.forEach(row -> System.out.println(row.getString(NAME)));
            }
        }
    }
}
```

It prints:

```
cities: 2 matching rows
Asuncion
Santiago
```

- `FileSource.directory` lists the files of the directory matching the glob. `*.parquet` matches the files of the directory itself, and `**/*.parquet` the files of its subdirectories too.
- `FilesetCatalog.open` merges the listed files into one dataset, named after the directory. Opening the catalog reads no file. The first call to `dataset(name)` reads the footers of the files.
- The dataset has the read methods of a single file: `read`, `readBatches`, `count`, `bounds` and `explain`, with the same predicates, projections and read options.
- Closing the catalog closes the files and the source.

The two files here have the same columns, but they do not have to: see [Files with different columns](#files-with-different-columns).

A read drains up to eight files at once, and the rows of different files come in no fixed order.

## Skip files

A dataset skips a file when the statistics in its footer rule it out, the way a single file skips row groups. `explain` shows the decisions on the files without reading the rows:

```java
import io.tileverse.parquetry.dataset.explain.DatasetExplainPlan;

DatasetExplainPlan plan = dataset.explain(filter, Projection.ALL, ReadOptions.DEFAULTS);
System.out.println(plan.toAsciiTable());
```

For the filter of the sample, the plan starts with the files:

```
1 kept, 1 skipped  (2 rows pruned without opening a file)

location                                 outcome         rows   reason
part-0.parquet                           SKIP               2   GtEq id: value outside [min, max]
part-1.parquet                           KEEP               2   kept
```

The ids of `part-0.parquet` lie between 1 and 2, and the read never opens it. A kept file is read like a single file, skipping row groups and pages, and the plan lists these decisions after the files.

## Read files from object storage

`FileSource.open` takes the URI of a directory or a bucket prefix, and a glob:

```java
import java.net.URI;
import java.util.Properties;

URI cities = URI.create("s3://my-bucket/cities/");
FileSource files = FileSource.open(cities, "**/*.parquet", new Properties());
```

A `file:` URI, or a URI without a scheme, names a local directory. Another scheme opens a tileverse `Storage` with the backend modules of [Cloud storage](cloud-storage.md#choose-a-backend), configured by the `storage.*` entries of the properties. The byte-range cache stays off unless the properties set `storage.caching.enabled=true`.

`FileSource.openObject(uri, properties)` serves one known object without listing its prefix. A credential allowed to read the object, and not to list the bucket, is enough.

## Skip partitions

A Hive-partitioned tree puts partition keys and their values in the names of its directories, as `key=value`:

```
cities/
  country=AR/part-0.parquet
  country=UY/part-0.parquet
```

`FileSource.directory(directory, "**/*.parquet")` lists both files, and the catalog reads them as one dataset. A filter on the key skips the files of the other partitions without opening them. With `col("country").eq("UY")`, the plan shows:

```
location                                 outcome         rows   reason
country=AR/part-0.parquet                SKIP               2   Eq country: value outside [min, max]
country=UY/part-0.parquet                KEEP               2   kept
```

The files of the sample have no `country` column. The dataset then adds one, after the columns of the files. For the rows of a file, the added column holds the value written in the path of that file. Its type comes from the values in the paths: whole numbers, decimal numbers, dates written as `yyyy-MM-dd`, or strings otherwise. Rows read null in this column when the path of their file has no `country=` folder, or has the folder `country=__HIVE_DEFAULT_PARTITION__`.

Some files may already store a `country` column. The dataset then keeps the type of that column, and still uses the path values to skip files. Files without the column take the value from their path, parsed as that type. This works for boolean, integer, floating-point, date and string columns. For other types, such as a decimal, `dataset(name)` fails when a file lacks the column.

`key=value` folders above the listed directory count as partitions too: listing `cities/country=UY/` still gives the `country` column. File names never do: `country=UY.parquet` is a file, not a partition.

## Files with different columns

The files of a dataset can have different columns. The dataset has the union of their top-level columns, matched by exact name, case included. Rows read null for the columns missing from their file. This holds for struct, list and map columns too.

Suppose `part-1.parquet` of the first sample also had a `population` column. The dataset would have three columns, `id`, `name` and `population`, and Rosario and Montevideo would read null for `population`. Filters see that null too: `col("population").gt(1000000L)` skips `part-0.parquet` without opening it, and `col("population").isNull()` keeps its two rows.

Columns with the same name must have the same type. Plain numbers are the exception: `INT32` with `INT64` reads as `INT64`, and `FLOAT` with `DOUBLE` reads as `DOUBLE`. Dates, decimals, times and unsigned integers never widen, and structs must have the same fields in the same order. Any other difference makes `dataset(name)` throw a `ParquetSchemaException`, with a message naming the column, the two types and one file of each.

GeoParquet files must also agree on the primary geometry column, and on the coordinate reference system, the encoding and the edges of each geometry column. Files without the geometry column are exempt.

DuckDB reads such files with `read_parquet(..., union_by_name = true)`. Parquetry is stricter. Names match exactly, structs do not merge field by field, and a type difference other than the two widenings is an error, where DuckDB falls back to a wider type such as text.

## One dataset per file

`FilesetCatalog.openPerFile(files)` makes each listed file its own dataset, named after the file without its extension. The files need not share a schema. Over a directory holding `rivers.parquet` and `lakes.parquet`, `catalog.datasets()` returns `[lakes, rivers]`.

## One dataset per partition

`FilesetCatalog.openPerPartition(files, partitionDepth)` makes each Hive partition its own dataset. The files below the same `key=value` folders are merged, and can have [different columns](#files-with-different-columns). The dataset is named after those folders, as a valid XML name: `theme=buildings/type=building/` becomes `theme_buildings_type_building`. Files outside any `key=value` folder become datasets too, named after the file.

`partitionDepth` limits the split to the first levels of the tree:

- `OptionalInt.empty()` splits on all levels.
- `OptionalInt.of(1)` splits on the first level only. `theme=buildings/` is the dataset `theme_buildings`, holding the files of all its `type=` folders. `type` is then a column, and a filter on it skips the files of the other types.
- `OptionalInt.of(0)` does not split. The partitioned files below the same folder form one dataset, named after that folder.

Opening the catalog reads no file. `dataset(name)` reads the footers of that partition only.

## Where to go next

- [Filter rows](filter.md) builds the predicates, which work the same on a dataset.
- [Cloud storage](cloud-storage.md) lists the backends and their modules.
- [Read columnar batches](read-batches.md) reads column vectors, with `dataset.readBatches`.

## Under the hood

- [The read path](../concepts/read-path.md) follows the read of one file, as run by a dataset on the kept files.
