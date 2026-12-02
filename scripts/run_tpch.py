#!/usr/bin/env python
"""Run the TPC-H queries in tests/tpch against a Spark Connect server, one by one.

Start a server first, for example:
    cargo run --release -- --port 15002 --spark-version 4.3.0

Then:
    .venv/bin/python scripts/run_tpch.py                    # all queries
    .venv/bin/python scripts/run_tpch.py 1 6 15             # selected queries
    .venv/bin/python scripts/run_tpch.py 3 --show 5         # print the first 5 result rows
    .venv/bin/python scripts/run_tpch.py --remote sc://host:15002 --data /path/to/tpch-sf10
"""

import argparse
import os
import re
import sys
import time
from pathlib import Path

# pyspark-client 4.3 exits on import without a Spark distribution; the value is unused.
os.environ.setdefault("SPARK_HOME", "/nonexistent-spark-home")

from pyspark.sql import SparkSession  # noqa: E402

CRATE_DIR = Path(__file__).resolve().parent.parent
TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]


def split_statements(sql):
    """Split a script on ';' outside string literals."""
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


def to_spark_sql(statement):
    # Spark refuses a permanent view over temporary views, so q15's view must be temporary.
    statement = re.sub(r"(?i)^\s*create\s+view\b", "CREATE OR REPLACE TEMPORARY VIEW", statement)
    statement = re.sub(r"(?i)^\s*drop\s+view\b", "DROP VIEW IF EXISTS", statement)
    return statement


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("queries", nargs="*", type=int, help="query numbers to run (default: all)")
    parser.add_argument("--remote", default=os.environ.get("SPARK_REMOTE", "sc://localhost:15002"))
    parser.add_argument("--data", default=os.environ.get("TPCH_DATA", "/Users/marko/TMP/tpch_data/tpch-data-sf1"))
    parser.add_argument("--query-dir", default=str(CRATE_DIR / "tests" / "tpch"))
    parser.add_argument("--show", type=int, default=0, metavar="N", help="print the first N rows of each result")
    args = parser.parse_args()

    files = {}
    for p in Path(args.query_dir).glob("*.sql"):
        m = re.fullmatch(r"q(\d+)\.sql", p.name, re.IGNORECASE)
        if m:
            files[int(m.group(1))] = p
    numbers = args.queries or sorted(files)
    missing = [n for n in numbers if n not in files]
    if missing:
        sys.exit(f"no query file for: {missing}")

    print(f"connecting to {args.remote}")
    spark = SparkSession.builder.remote(args.remote).getOrCreate()
    print(f"server Spark version {spark.version}")

    for table in TABLES:
        path = Path(args.data) / table
        spark.read.parquet(str(path)).createOrReplaceTempView(table)
        print(f"registered {table:<9} <- {path}")
    print()

    results = []
    for n in numbers:
        start = time.perf_counter()
        try:
            rows = None
            for statement in split_statements(files[n].read_text()):
                df = spark.sql(to_spark_sql(statement))
                if df.columns:  # a query (commands already ran inside spark.sql)
                    rows = df.collect()
            elapsed = time.perf_counter() - start
            print(f"q{n:<3} OK     {elapsed:8.2f}s  {len(rows) if rows is not None else 0} rows")
            if args.show and rows:
                for row in rows[: args.show]:
                    print(f"       {tuple(row)}")
            results.append((n, True, elapsed))
        except Exception as e:  # noqa: BLE001 - report and continue with the next query
            elapsed = time.perf_counter() - start
            message = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
            print(f"q{n:<3} FAILED {elapsed:8.2f}s  {type(e).__name__}: {message[:300]}")
            results.append((n, False, elapsed))

    passed = [n for n, ok, _ in results if ok]
    failed = [n for n, ok, _ in results if not ok]
    total = sum(t for _, _, t in results)
    print(f"\n{len(passed)}/{len(results)} queries ran in {total:.1f}s")
    if failed:
        print("failed: " + ", ".join(f"q{n}" for n in failed))
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
