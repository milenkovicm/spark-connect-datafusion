# spark-connect-datafusion

A standalone [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) server that turns Spark plans into [DataFusion](https://datafusion.apache.org/) logical plans and runs them in a local DataFusion `SessionContext`.

> [!NOTE]
> Parts of this project has been derived from third-party Apache-2.0 code; see [NOTICE](NOTICE).

> [!WARNING]
> Should you need production grade spark connect server for datafusion use <https://github.com/lakehq/sail>, this project is only for exploration purposes.

## Running

```bash
cargo run --release -- --port 15002
```

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.range(10).filter("id > 3").groupBy((F.col("id") % 2).alias("k")).count().show()
```

Options (`--help`): `--ip`, `--port`, `--spark-version` (the Spark version reported to clients,
which also selects the Spark configuration defaults; default `4.1.0`), `--target-partitions`,
and `--session-timeout-secs`.

## Customizing the DataFusion session

Each Spark session gets its own DataFusion `SessionContext`. To add your own runtime
environment, object stores, UDFs, catalogs, optimizer rules or config options, pass a state
customizer to the session manager:

```rust
let options = SessionManagerOptions::default().with_state_customizer(move |key, mut builder| {
    builder.scalar_functions().get_or_insert_default().push(Arc::new(my_udf()));
    Ok(builder.with_runtime_env(Arc::clone(&shared_runtime)))
});
let server = SparkConnectServer::new(SessionManager::new(options));
```

The builder already contains what the server needs (the `SparkSession` config extension,
the `spark_catalog.default` catalog, the session time zone and the `datafusion-spark`
functions). Add to it rather than replacing its config. The hook runs once per Spark session;
`key` gives the user and session ID. See [examples/custom_session.rs](examples/custom_session.rs)
(`SPARK_VERSION=4.3.0 cargo run --example custom_session -- 15002`).

The same hook can send execution to a [Ballista](https://datafusion.apache.org/ballista/) cluster:
[examples/ballista_session.rs](examples/ballista_session.rs) upgrades each session state for a
remote scheduler (`BALLISTA_SCHEDULER=df://localhost:50050 cargo run --example ballista_session -- 15002`).

## Architecture

```text
Spark Connect protobuf ──(proto/)──▶ spec (IR) ──(resolver/)──▶ DataFusion LogicalPlan ──▶ local execution
SQL text ──(sql/parser, sql/analyzer)──▶ spec ──┘
```

| Module | Notes |
| --- | --- |
| `proto/spark/connect/*.proto`, `build.rs`, `data/config` | proto codegen and Spark config tables (3.5–4.3) |
| `spec/` | intermediate representation of Spark plans |
| `sql/parser`, `sql/analyzer`, `sql-macro/` | Spark SQL dialect → `spec` |
| `proto/*.rs` | protobuf → `spec` (geo/variant types removed) |
| `server.rs`, `executor.rs`, `service/`, `config.rs`, `session.rs`, `error.rs`, `schema.rs` | gRPC service, reattachable execution, config RPC, analyze RPC |
| `common/` | Spark display formatting, JSON schema types, error mapping |
| `resolver/formatter.rs`, `resolver/literal.rs`, `resolver/data_type.rs`, `resolver/show.rs` (formatting) | Spark display names, literals, types, `show()` |
| `resolver/{mod,expression,function,query,command,state}.rs`, `session_manager.rs`, `main.rs` | `spec` → DataFusion `LogicalPlan`, sessions, server entry point |

### Resolver design

Rather than giving every column an opaque internal name, this resolver keeps the
user-visible names and uses DataFusion qualifiers. It records which columns each Spark
`plan_id` produced, so that references like `df["col"]` still resolve after joins. When a join
would produce ambiguous names, it re-qualifies the conflicting side.

Spark functions resolve in this order:

1. Operators and Spark-specific forms (e.g. `/`, `when`, `struct`, `count(*)`,
   `collect_list`).
2. A small alias table.
3. Any function registered in the session: DataFusion built-ins, overridden by
   [`datafusion-spark`](https://crates.io/crates/datafusion-spark).

## Supported

- **SQL:** queries, CTEs, subqueries, temporary views, `CREATE TABLE [AS SELECT]`,
  `INSERT`, `SET`, `EXPLAIN`, `DESCRIBE`, `SHOW TABLES`.
- **DataFrame relations:**
  - read (named table, parquet/csv/json/avro/arrow/text)
  - `select`/`selectExpr`, `filter`, `withColumn(s)`, `withColumnRenamed`, `drop`, `toDF`
  - joins (all types, `on`/`using`/natural)
  - `union`/`unionByName`/`intersect`/`except`, `orderBy`, `limit`/`offset`/`tail`
  - `groupBy`/`agg` including rollup/cube/grouping sets, `pivot`/`unpivot`
  - `distinct`/`dropDuplicates`, `sample`/`sampleBy`, window functions, `explode`/`inline`
  - `range`, `createDataFrame`, `repartition`, hints
- **NA and stat functions:** `fillna`, `dropna`, `replace`, `describe`, `summary`, `cov`,
  `corr`, `approxQuantile`, `crosstab`.
- **Commands:**
  - `show`, temporary views (local and global)
  - `write` (parquet/csv/json, all save modes, `partitionBy`), `saveAsTable`, `insertInto`,
    `writeTo`
  - catalog API (databases, tables, columns, functions)
- **RPCs:** `ExecutePlan`, `AnalyzePlan` (schema, explain, tree string, DDL parse, version, …),
  `Config`, `Interrupt`, `ReattachExecute`, `ReleaseExecute`, `ReleaseSession`.

## Not supported

These need infrastructure that this crate intentionally does not provide:

- Python/pandas UDFs and UDTFs: `mapInPandas`, `applyInPandas`, `cogroup`, …
- Streaming
- Delta Lake, Iceberg and external catalogs (Hive, Glue, Unity)
- Checkpoint and caching
- Geospatial and variant types
- Distributed execution
- ML

Functions missing from DataFusion and `datafusion-spark` fail with `UNRESOLVED_ROUTINE`.
