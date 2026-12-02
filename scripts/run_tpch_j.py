# %%
import argparse
import os
import re
import sys
import time
from pathlib import Path

# pyspark-client 4.3 exits on import without a Spark distribution; the value is unused.
os.environ.setdefault("SPARK_HOME", "/nonexistent-spark-home")

from pyspark.sql import SparkSession  # noqa: E402


TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]

query_dir = "../tests/tpch/"
remote = "sc://127.0.0.1:15002"
data = "/Users/marko/TMP/tpch_data/tpch-data-sf1"
queries = []
show = True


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



files = {}
for p in Path(query_dir).glob("*.sql"):
    m = re.fullmatch(r"q(\d+)\.sql", p.name, re.IGNORECASE)
    if m:
        files[int(m.group(1))] = p

print(files)

numbers = queries or sorted(files)
missing = [n for n in numbers if n not in files]
if missing:
    sys.exit(f"no query file for: {missing}")


print(f"connecting to {remote}")
spark = SparkSession.builder.remote(remote).getOrCreate()
print(f"server Spark version {spark.version}")


for table in TABLES:
    path = Path(data) / table
    spark.read.parquet(str(path)).createOrReplaceTempView(table)
    print(f"registered {table:<9} <- {path}")
print()

# %%

results = []
for n in numbers:
    start = time.perf_counter()
    try:
        rows = None
        for statement in split_statements(files[n].read_text()):
            print("running ", n)
            df = spark.sql(to_spark_sql(statement))
            if df.columns:  # a query (commands already ran inside spark.sql)
                rows = df.collect()
        elapsed = time.perf_counter() - start
        print(f"q{n:<3} OK     {elapsed:8.2f}s  {len(rows) if rows is not None else 0} rows")
        if show and rows:
            for row in rows[: show]:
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


# %%