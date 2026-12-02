"""Runs every TPC-H query (tests/tpch/q*.sql) through PySpark against the Connect server.

A test passes when the query parses, analyzes and executes; results are not validated.

Data: a directory with one sub-directory of parquet files per TPC-H table
(``TPCH_DATA``, default ``/Users/marko/TMP/tpch_data/tpch-data-sf1``). The tables are
registered as temporary views with ``spark.read.parquet(...)``.

The query files are kept as they are; ``spark_sql()`` applies the few rewrites needed to
make them valid Spark SQL.

Run:  .venv/bin/pytest pytests/test_tpch.py -v
      TPCH_DATA=/path/to/sf10 .venv/bin/pytest pytests/test_tpch.py -k q1
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

QUERY_DIR = Path(__file__).resolve().parent.parent / "tests" / "tpch"
DATA_DIR = Path(os.environ.get("TPCH_DATA", "/Users/marko/TMP/tpch_data/tpch-data-sf1"))
TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
QUERY_TIMEOUT = int(os.environ.get("TPCH_TIMEOUT", "900"))

pytestmark = [
    pytest.mark.tpch,
    pytest.mark.skipif(not DATA_DIR.is_dir(), reason=f"TPC-H data not found at {DATA_DIR}"),
]


def _query_files() -> dict[int, Path]:
    files = {}
    for p in QUERY_DIR.glob("*.sql"):
        m = re.fullmatch(r"q(\d+)\.sql", p.name, re.IGNORECASE)
        if m:
            files[int(m.group(1))] = p
    return dict(sorted(files.items()))


QUERIES = _query_files()


def split_statements(sql: str) -> list[str]:
    """Splits a script on ``;`` outside string literals and drops empty statements."""
    out, buf, quote = [], [], None
    for ch in sql:
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch == ";":
            out.append("".join(buf))
            buf = []
            continue
        buf.append(ch)
    out.append("".join(buf))
    return [s.strip() for s in out if s.strip()]


def spark_sql(statement: str) -> str:
    """Rewrites that turn the TPC-H text into valid Spark SQL."""
    # Spark refuses a permanent view that references temporary views (our tables), so the
    # q15 helper view must be a temporary one.
    statement = re.sub(r"(?i)^\s*create\s+view\b", "CREATE OR REPLACE TEMPORARY VIEW", statement)
    statement = re.sub(r"(?i)^\s*drop\s+view\b", "DROP VIEW IF EXISTS", statement)
    return statement


@pytest.fixture(scope="module")
def tpch(spark):
    for table in TABLES:
        path = DATA_DIR / table
        if not path.is_dir():
            pytest.skip(f"missing table directory {path}")
        spark.read.parquet(str(path)).createOrReplaceTempView(table)
    return spark


@pytest.mark.timeout(QUERY_TIMEOUT)
@pytest.mark.parametrize("n", list(QUERIES), ids=[f"q{n}" for n in QUERIES])
def test_tpch_query_runs(tpch, n):
    executed_query = False
    for statement in split_statements(QUERIES[n].read_text()):
        df = tpch.sql(spark_sql(statement))
        # Commands run eagerly in spark.sql(); queries need an action to execute.
        if df.columns:
            df.collect()
            executed_query = True
    assert executed_query, "query file produced no result set"
