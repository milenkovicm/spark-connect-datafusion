# PySpark compatibility suite

Black-box tests that drive the server through the official `pyspark-client` and assert
Spark 4.x behaviour (ANSI mode on, the Spark default). **A failing test is a gap**, not a broken
test; expectations come from Spark semantics, not from what the server currently does.

## Setup

```bash
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python -r pytests/requirements-test.txt
```

`pyspark-client` 4.3 exits on import when it cannot find a Spark distribution; the suite and
scripts set `SPARK_HOME=/nonexistent-spark-home` to work around it (the value is unused).

## Running

```bash
scripts/run_compat.sh                     # build, run tests, probe functions, write report
scripts/run_compat.sh -k joins            # extra args go to pytest
.venv/bin/pytest pytests/test_sql.py -x   # plain pytest; starts its own server
SPARK_REMOTE=sc://localhost:15002 .venv/bin/pytest pytests   # reuse a running server
```

`conftest.py` starts `target/debug/spark-connect-datafusion` (override with `SCDF_BIN`) on a free
port and reports the installed pyspark version as the Spark version (`SCDF_SPARK_VERSION`).

Outputs in `pytests/reports/` (git-ignored):

| File | Contents |
| --- | --- |
| `results.json` | every test outcome with error type/message/condition |
| `functions.json` | `scripts/probe_functions.py`: which of the ~520 `pyspark.sql.functions` resolve |
| `GAPS.md` | `scripts/gap_report.py`: pass rate per area, top root causes, failures per area, missing functions |
| `server.log` | server output during the test run |

## Layout

| Module | Covers |
| --- | --- |
| `test_session.py` | version, config RPC, analyze RPCs, tags/interrupt, sessions, artifacts |
| `test_sql.py` | SQL queries, subqueries, set ops, generators, pivot, DDL/DML, SHOW/DESCRIBE, literals |
| `test_dataframe.py` | DataFrame construction, projections, sorting, sets, sampling, conversion |
| `test_joins.py` | all join types, conditions, df-column references after joins |
| `test_aggregation.py` | groupBy/agg, rollup/cube/grouping sets, pivot, ~40 aggregate functions, window functions |
| `test_functions.py` | ~400 scalar function cases (`SELECT expr` → expected value), auto column names, `F.*` builders |
| `test_io.py` | reader/writer formats & options, save modes, partitioning, saveAsTable/insertInto/writeTo |
| `test_catalog.py` | `spark.catalog` API |
| `test_na_stat.py` | `na.*`, `stat.*`, describe/summary |
| `test_errors.py` | exception classes, error conditions/SQLSTATE, ANSI runtime errors |
| `test_show.py` | byte-exact `show()` output |
| `test_unsupported.py` | README-documented non-features fail cleanly and leave the session usable |

Adding a function case: append `("sql expr", expected)` to the right list in `test_functions.py`.
