# Read execution strategy

Parquetry uses its original single-pass read pipeline by default. This preserves the normal behavior of spatial
pruning, page indexes, dictionary handling, ScreenMap probes, and query observers.

Applications that read selective predicates from high-latency remote objects can opt into staged predicate-first
execution and late materialization:

```java
ReadOptions options = ReadOptions.builder()
        .readStrategy(ReadStrategy.STAGED)
        .build();
```

`ReadStrategy.SINGLE_PASS` is the default. `ReadStrategy.STAGED` fetches predicate stages before output-only columns
and does not fetch a later stage after its survivor mask becomes empty. Selection is explicit; Parquetry does not use
dataset-specific heuristics or automatically switch strategies.

## GeoTools and GeoServer

The Parquet datastore exposes the optional `read-strategy` connection parameter:

| Value | Behavior |
| --- | --- |
| `single-pass` | Original pipeline; default when the parameter is absent |
| `staged` | Predicate-first acquisition and late materialization |

For a GeoServer datastore, add this connection parameter:

```xml
<entry key="read-strategy">staged</entry>
```

