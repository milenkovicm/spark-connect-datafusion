#!/usr/bin/env python
"""Probe which Spark SQL functions the server can resolve.

For every function exported by ``pyspark.sql.functions`` (which mirrors Spark's built-in
function registry) the probe analyzes ``SELECT <name>(<args>)`` and classifies the result:

  resolved     the plan analyzed successfully
  arity        the function exists, but the probe's argument guess was rejected
               (wrong number/type of arguments)
  missing      UNRESOLVED_ROUTINE - the function is not registered at all
  error        any other error (reported verbatim)

Only analysis (AnalyzePlan/schema) is used, nothing is executed, so this is fast and safe.
Semantic correctness is covered by pytests/test_functions.py.

Usage:
  scripts/probe_functions.py [--remote sc://localhost:15002] [--out pytests/reports/functions.json]
"""

from __future__ import annotations

import argparse
import inspect
import json
import os
import re
import sys
from collections import Counter
from pathlib import Path

os.environ.setdefault("SPARK_HOME", "/nonexistent-spark-home")

# pyspark.sql.functions helpers that are not SQL functions, or are SQL syntax rather than calls.
NOT_SQL_FUNCTIONS = {
    "col", "column", "lit", "expr", "udf", "udtf", "pandas_udf", "call_udf", "call_function",
    "broadcast", "asc", "desc", "asc_nulls_first", "asc_nulls_last", "desc_nulls_first",
    "desc_nulls_last", "when", "unwrap_udt", "arrow_udf", "arrow_udtf",
    "PandasUDFType", "UserDefinedFunction", "UserDefinedTableFunction", "ArrowUDFType",
    "session_user", "partitioning", "years", "months", "days", "hours", "bucket",
    "column", "functools", "sys", "warnings", "inspect", "overload", "TYPE_CHECKING",
    "ColumnOrName", "DataType", "cast", "Any", "Callable", "Dict", "Iterable", "List",
    "Optional", "Tuple", "Type", "Union", "ValuesView", "is_remote", "try_remote_functions",
    "get_active_spark_context", "to_str", "lambda", "PySparkTypeError", "PySparkValueError",
    "StringType", "ArrayType", "StructType",
}

# SQL names that differ from the pyspark function name.
SQL_NAME = {
    "countDistinct": "count",
    "count_distinct": "count",
    "sumDistinct": "sum",
    "sum_distinct": "sum",
    "approxCountDistinct": "approx_count_distinct",
    "bitwiseNOT": "~",
    "bitwise_not": "~",
    "shiftLeft": "shiftleft",
    "shiftRight": "shiftright",
    "shiftRightUnsigned": "shiftrightunsigned",
    "toDegrees": "degrees",
    "toRadians": "radians",
    "monotonically_increasing_id": "monotonically_increasing_id",
}

# A few argument lists for functions whose generic guess is wrong. The probe tries these first.
OVERRIDES = {
    "window": ["TIMESTAMP'2024-01-01 00:00:00'", "'5 minutes'"],
    "session_window": ["TIMESTAMP'2024-01-01 00:00:00'", "'5 minutes'"],
    "window_time": None,
    "from_json": ["'{}'", "'a int'"],
    "from_csv": ["'1'", "'a int'"],
    "from_xml": ["'<a>1</a>'", "'a int'"],
    "to_json": ["named_struct('a', 1)"],
    "to_csv": ["named_struct('a', 1)"],
    "to_xml": ["named_struct('a', 1)"],
    "schema_of_json": ["'{}'"],
    "schema_of_csv": ["'1'"],
    "schema_of_xml": ["'<a>1</a>'"],
    "json_tuple": ["'{}'", "'a'"],
    "get_json_object": ["'{}'", "'$.a'"],
    "sha2": ["'a'", "256"],
    "format_number": ["1.5", "2"],
    "format_string": ["'%s'", "'a'"],
    "printf": ["'%s'", "'a'"],
    "date_format": ["DATE'2024-01-01'", "'yyyy'"],
    "to_date": ["'2024-01-01'"],
    "to_timestamp": ["'2024-01-01'"],
    "date_trunc": ["'DAY'", "TIMESTAMP'2024-01-01 00:00:00'"],
    "trunc": ["DATE'2024-01-01'", "'MM'"],
    "transform": ["array(1)", "x -> x"],
    "filter": ["array(1)", "x -> x > 0"],
    "exists": ["array(1)", "x -> x > 0"],
    "forall": ["array(1)", "x -> x > 0"],
    "aggregate": ["array(1)", "0", "(a, x) -> a + x"],
    "reduce": ["array(1)", "0", "(a, x) -> a + x"],
    "zip_with": ["array(1)", "array(2)", "(x, y) -> x + y"],
    "map_filter": ["map('a', 1)", "(k, v) -> v > 0"],
    "map_zip_with": ["map('a', 1)", "map('a', 2)", "(k, a, b) -> a + b"],
    "transform_keys": ["map('a', 1)", "(k, v) -> k"],
    "transform_values": ["map('a', 1)", "(k, v) -> v"],
    "array_sort": ["array(2, 1)"],
    "sequence": ["1", "3"],
    "split": ["'a,b'", "','"],
    "split_part": ["'a,b'", "','", "1"],
    "regexp_extract": ["'a'", "'(a)'", "1"],
    "regexp_extract_all": ["'a'", "'(a)'", "1"],
    "regexp_replace": ["'a'", "'a'", "'b'"],
    "percentile": ["1", "0.5"],
    "percentile_approx": ["1", "0.5"],
    "approx_percentile": ["1", "0.5"],
    "make_date": ["2024", "1", "1"],
    "make_timestamp": ["2024", "1", "1", "0", "0", "0"],
    "make_timestamp_ntz": ["2024", "1", "1", "0", "0", "0"],
    "make_timestamp_ltz": ["2024", "1", "1", "0", "0", "0"],
    "make_interval": ["1"],
    "convert_timezone": ["'UTC'", "'UTC'", "TIMESTAMP_NTZ'2024-01-01 00:00:00'"],
    "from_utc_timestamp": ["TIMESTAMP'2024-01-01 00:00:00'", "'UTC'"],
    "to_utc_timestamp": ["TIMESTAMP'2024-01-01 00:00:00'", "'UTC'"],
    "count_min_sketch": ["1", "0.5D", "0.5D", "1"],
    "histogram_numeric": ["1", "2"],
    "elt": ["1", "'a'"],
    "map_from_arrays": ["array('a')", "array(1)"],
    "map_from_entries": ["array(struct('a', 1))"],
    "str_to_map": ["'a:1'"],
    "inline": ["array(struct(1))"],
    "inline_outer": ["array(struct(1))"],
    "stack": ["1", "1"],
    "named_struct": ["'a'", "1"],
    "struct": ["1"],
    "array": ["1"],
    "create_map": None,
    "map": ["'a'", "1"],
    "ntile": None,
    "nth_value": None,
    "lag": None,
    "lead": None,
    "rank": None,
    "dense_rank": None,
    "percent_rank": None,
    "cume_dist": None,
    "row_number": None,
    "grouping": None,
    "grouping_id": None,
    "to_number": ["'1'", "'9'"],
    "try_to_number": ["'1'", "'9'"],
    "to_char": ["1", "'9'"],
    "to_varchar": ["1", "'9'"],
    "parse_url": ["'http://a/b'", "'HOST'"],
    "try_parse_url": ["'http://a/b'", "'HOST'"],
    "aes_encrypt": ["'a'", "'0000111122223333'"],
    "aes_decrypt": ["unhex('00')", "'0000111122223333'"],
    "try_aes_decrypt": ["unhex('00')", "'0000111122223333'"],
    "hll_sketch_estimate": ["hll_sketch_agg(1)"],
    "hll_union": ["hll_sketch_agg(1)", "hll_sketch_agg(1)"],
    "bitmap_count": ["X'00'"],
    "bitmap_or_agg": ["X'00'"],
    "bitmap_and_agg": ["X'00'"],
    "try_reflect": ["'java.util.UUID'", "'randomUUID'"],
    "reflect": ["'java.util.UUID'", "'randomUUID'"],
    "java_method": ["'java.util.UUID'", "'randomUUID'"],
    "assert_true": ["true"],
    "raise_error": None,
    "regr_avgx": ["1", "1"],
}

# Generic argument guesses, tried in order when there is no override.
GENERIC = [
    [],
    ["1"],
    ["'a'"],
    ["array(1, 2)"],
    ["DATE'2024-01-01'"],
    ["map('a', 1)"],
    ["1", "1"],
    ["'a'", "'a'"],
    ["'a'", "1"],
    ["array(1)", "1"],
    ["DATE'2024-01-01'", "1"],
    ["map('a', 1)", "'a'"],
    ["array(1)", "array(1)"],
    ["'a'", "1", "'a'"],
    ["1", "1", "1"],
    ["'a'", "'a'", "'a'"],
]

MISSING_RE = re.compile(r"UNRESOLVED_ROUTINE|Cannot resolve routine|Invalid function|not found", re.I)
ARITY_RE = re.compile(
    r"WRONG_NUM_ARGS|does not support|argument|No function matches|DATATYPE_MISMATCH|"
    r"coerc|expects|requires|Expect|signature|Invalid|cannot be cast|type",
    re.I,
)


def function_names() -> list[str]:
    from pyspark.sql import functions as F

    names = []
    for name in sorted(getattr(F, "__all__", dir(F))):
        if name.startswith("_") or name in NOT_SQL_FUNCTIONS:
            continue
        obj = getattr(F, name, None)
        if not inspect.isfunction(obj):
            continue
        names.append(name)
    return names


def probe(spark, name: str) -> dict:
    sql_name = SQL_NAME.get(name, name)
    if sql_name in ("~",):
        attempts = [("~1", "~1")]
    else:
        guesses = []
        if name in OVERRIDES and OVERRIDES[name] is not None:
            guesses.append(OVERRIDES[name])
        if name in OVERRIDES and OVERRIDES[name] is None:
            guesses = [None]
        else:
            guesses += [g for g in GENERIC if g not in guesses]
        attempts = []
        for args in guesses:
            if args is None:
                attempts.append((f"{sql_name} (window/special)", None))
            else:
                attempts.append((f"{sql_name}({', '.join(args)})", f"SELECT {sql_name}({', '.join(args)})"))

    last_err = None
    saw_arity = False
    for label, sql in attempts:
        if sql is None:
            # Window-only / special functions: probe via an OVER clause.
            sql = f"SELECT {sql_name}({'1' if sql_name in ('ntile', 'nth_value', 'lag', 'lead') else ''}"
            sql += ", 1" if sql_name == "nth_value" else ""
            sql += ") OVER (ORDER BY 1)"
            if sql_name in ("grouping", "grouping_id"):
                sql = f"SELECT {sql_name}(a) FROM VALUES (1) AS t(a) GROUP BY ROLLUP(a)"
            if sql_name == "raise_error":
                sql = "SELECT raise_error('x')"
            if sql_name == "create_map":
                sql = "SELECT map('a', 1)"
            label = sql
        try:
            spark.sql(sql).schema
            return {"name": name, "sql_name": sql_name, "status": "resolved", "probe": label}
        except Exception as e:  # noqa: BLE001
            msg = str(e).splitlines()[0][:300] if str(e) else type(e).__name__
            last_err = msg
            if MISSING_RE.search(msg) and sql_name.lower() in msg.lower():
                return {"name": name, "sql_name": sql_name, "status": "missing", "probe": label, "error": msg}
            if ARITY_RE.search(msg):
                saw_arity = True
    return {
        "name": name,
        "sql_name": sql_name,
        "status": "arity" if saw_arity else "error",
        "probe": attempts[0][0] if attempts else "",
        "error": last_err,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--remote", default=os.environ.get("SPARK_REMOTE", "sc://localhost:15002"))
    parser.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "pytests/reports/functions.json"))
    parser.add_argument("--only", nargs="*", help="probe only these names")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote(args.remote).getOrCreate()
    names = args.only or function_names()
    results = []
    for i, name in enumerate(names, 1):
        r = probe(spark, name)
        results.append(r)
        mark = {"resolved": ".", "arity": "a", "missing": "M", "error": "E"}[r["status"]]
        print(mark, end="", flush=True)
        if i % 80 == 0:
            print()
    print()

    try:
        server_fns = sorted({f.name for f in spark.catalog.listFunctions()})
    except Exception as e:  # noqa: BLE001
        server_fns = []
        print(f"listFunctions failed: {e}", file=sys.stderr)

    counts = Counter(r["status"] for r in results)
    print(
        f"{len(results)} functions: {counts['resolved']} resolved, {counts['arity']} exist (probe args rejected), "
        f"{counts['missing']} missing, {counts['error']} other errors"
    )
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"results": results, "server_functions": server_fns}, indent=1))
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
