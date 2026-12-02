"""Spark SQL statements submitted through ``spark.sql``."""

import datetime

import pytest
from conftest import rows, sorted_rows


def q(spark, sql, **kw):
    return rows(spark.sql(sql, **kw))


# --------------------------------------------------------------------------------------------
# Queries
# --------------------------------------------------------------------------------------------


def test_select_literal(spark):
    assert q(spark, "SELECT 1, 'a', true, NULL") == [(1, "a", True, None)]


def test_select_column_names(spark):
    assert spark.sql("SELECT 1, 1 + 1, upper('a'), 'a' AS x").columns == [
        "1",
        "(1 + 1)",
        "upper(a)",
        "x",
    ]


def test_values(spark):
    assert q(spark, "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(id, v) ORDER BY id") == [
        (1, "a"),
        (2, "b"),
    ]


def test_range_tvf(spark):
    assert q(spark, "SELECT * FROM range(3)") == [(0,), (1,), (2,)]


def test_range_tvf_step(spark):
    assert q(spark, "SELECT id FROM range(1, 10, 4)") == [(1,), (5,), (9,)]


def test_where_order_limit(spark):
    sql = "SELECT id FROM VALUES (3), (1), (2), (5), (4) AS t(id) WHERE id > 1 ORDER BY id DESC LIMIT 2"
    assert q(spark, sql) == [(5,), (4,)]


def test_offset(spark):
    sql = "SELECT id FROM VALUES (1), (2), (3), (4) AS t(id) ORDER BY id LIMIT 2 OFFSET 1"
    assert q(spark, sql) == [(2,), (3,)]


def test_order_nulls(spark):
    sql = "SELECT v FROM VALUES (2), (NULL), (1) AS t(v) ORDER BY v ASC NULLS LAST"
    assert q(spark, sql) == [(1,), (2,), (None,)]
    sql = "SELECT v FROM VALUES (2), (NULL), (1) AS t(v) ORDER BY v DESC"
    # Spark default: NULLS LAST for DESC
    assert q(spark, sql) == [(2,), (1,), (None,)]


def test_group_by_having(spark):
    sql = """
        SELECT k, count(*) AS c, sum(v) AS s
        FROM VALUES ('a', 1), ('a', 2), ('b', 3) AS t(k, v)
        GROUP BY k HAVING count(*) > 1
    """
    assert q(spark, sql) == [("a", 2, 3)]


def test_group_by_ordinal(spark):
    sql = "SELECT k, count(*) FROM VALUES ('a'), ('a'), ('b') AS t(k) GROUP BY 1 ORDER BY 1"
    assert q(spark, sql) == [("a", 2), ("b", 1)]


def test_group_by_all(spark):
    sql = "SELECT k, count(*) FROM VALUES ('a'), ('a'), ('b') AS t(k) GROUP BY ALL ORDER BY k"
    assert q(spark, sql) == [("a", 2), ("b", 1)]


def test_order_by_all(spark):
    sql = "SELECT k FROM VALUES ('b'), ('a') AS t(k) ORDER BY ALL"
    assert q(spark, sql) == [("a",), ("b",)]


def test_rollup_cube_grouping_sets(spark):
    base = "FROM VALUES ('a', 'x', 1), ('a', 'y', 2), ('b', 'x', 3) AS t(k1, k2, v)"
    assert len(q(spark, f"SELECT k1, k2, sum(v) {base} GROUP BY ROLLUP(k1, k2)")) == 6
    assert len(q(spark, f"SELECT k1, k2, sum(v) {base} GROUP BY CUBE(k1, k2)")) == 8
    gs = q(spark, f"SELECT k1, k2, sum(v) {base} GROUP BY GROUPING SETS ((k1), (k2))")
    assert sorted(gs, key=str) == sorted(
        [("a", None, 3), ("b", None, 3), (None, "x", 4), (None, "y", 2)], key=str
    )


def test_grouping_id(spark):
    sql = """SELECT k, grouping(k), grouping_id(k), sum(v) FROM VALUES ('a', 1) AS t(k, v)
             GROUP BY ROLLUP(k) ORDER BY 2"""
    assert q(spark, sql) == [("a", 0, 0, 1), (None, 1, 1, 1)]


def test_cte(spark):
    sql = "WITH a AS (SELECT 1 AS x), b AS (SELECT x + 1 AS y FROM a) SELECT * FROM b"
    assert q(spark, sql) == [(2,)]


def test_scalar_subquery(spark):
    assert q(spark, "SELECT (SELECT max(v) FROM VALUES (1), (5) AS t(v)) AS m") == [(5,)]


def test_in_subquery(spark):
    sql = "SELECT v FROM VALUES (1), (2), (3) AS t(v) WHERE v IN (SELECT 2 UNION ALL SELECT 3) ORDER BY v"
    assert q(spark, sql) == [(2,), (3,)]


def test_exists_subquery(spark):
    sql = """SELECT a FROM VALUES (1), (2) AS t(a)
             WHERE EXISTS (SELECT 1 FROM VALUES (2) AS u(b) WHERE u.b = t.a)"""
    assert q(spark, sql) == [(2,)]


def test_correlated_scalar_subquery(spark):
    sql = """SELECT a, (SELECT count(*) FROM VALUES (1), (1), (2) AS u(b) WHERE u.b = t.a) AS c
             FROM VALUES (1), (2), (3) AS t(a) ORDER BY a"""
    assert q(spark, sql) == [(1, 2), (2, 1), (3, 0)]


def test_set_operations(spark):
    a = "SELECT * FROM VALUES (1), (2), (2), (3) AS t(v)"
    b = "SELECT * FROM VALUES (2), (4) AS t(v)"
    assert sorted(q(spark, f"{a} UNION {b}")) == [(1,), (2,), (3,), (4,)]
    assert len(q(spark, f"{a} UNION ALL {b}")) == 6
    assert q(spark, f"{a} INTERSECT {b}") == [(2,)]
    assert sorted(q(spark, f"{a} EXCEPT {b}")) == [(1,), (3,)]
    assert sorted(q(spark, f"{a} EXCEPT ALL {b}")) == [(1,), (2,), (3,)]
    assert sorted(q(spark, f"{a} INTERSECT ALL {a}")) == [(1,), (2,), (2,), (3,)]


def test_joins_sql(spark):
    l = "(SELECT * FROM VALUES (1, 'a'), (2, 'b') AS l(id, x))"
    r = "(SELECT * FROM VALUES (2, 'B'), (3, 'C') AS r(id, y))"
    assert q(spark, f"SELECT * FROM {l} l JOIN {r} r USING (id)") == [(2, "b", "B")]
    assert len(q(spark, f"SELECT * FROM {l} l FULL OUTER JOIN {r} r ON l.id = r.id")) == 3
    assert q(spark, f"SELECT * FROM {l} l LEFT SEMI JOIN {r} r ON l.id = r.id") == [(2, "b")]
    assert q(spark, f"SELECT * FROM {l} l LEFT ANTI JOIN {r} r ON l.id = r.id") == [(1, "a")]
    assert len(q(spark, f"SELECT * FROM {l} l CROSS JOIN {r} r")) == 4
    assert q(spark, f"SELECT * FROM {l} NATURAL JOIN {r}") == [(2, "b", "B")]


def test_case_when(spark):
    sql = "SELECT CASE WHEN v > 1 THEN 'big' WHEN v = 1 THEN 'one' ELSE 'small' END FROM VALUES (0), (1), (2) AS t(v)"
    assert q(spark, sql) == [("small",), ("one",), ("big",)]


def test_simple_case(spark):
    assert q(spark, "SELECT CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' END") == [("b",)]


def test_window_sql(spark):
    sql = """SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) rn,
                    sum(v) OVER (PARTITION BY k) s
             FROM VALUES ('a', 1), ('a', 2), ('b', 3) AS t(k, v) ORDER BY k, v"""
    assert q(spark, sql) == [("a", 1, 1, 3), ("a", 2, 2, 3), ("b", 3, 1, 3)]


def test_named_window(spark):
    sql = """SELECT v, rank() OVER w FROM VALUES (1), (2) AS t(v) WINDOW w AS (ORDER BY v)"""
    assert q(spark, sql) == [(1, 1), (2, 2)]


def test_qualify(spark):
    sql = """SELECT k, v FROM VALUES ('a', 1), ('a', 2), ('b', 3) AS t(k, v)
             QUALIFY row_number() OVER (PARTITION BY k ORDER BY v DESC) = 1 ORDER BY k"""
    assert q(spark, sql) == [("a", 2), ("b", 3)]


def test_lateral_view_explode(spark):
    sql = "SELECT id, e FROM VALUES (1, array(10, 20)) AS t(id, arr) LATERAL VIEW explode(arr) x AS e"
    assert q(spark, sql) == [(1, 10), (1, 20)]


def test_lateral_view_outer(spark):
    sql = "SELECT id, e FROM VALUES (1, array()) AS t(id, arr) LATERAL VIEW OUTER explode(arr) x AS e"
    assert q(spark, sql) == [(1, None)]


def test_explode_in_select(spark):
    assert q(spark, "SELECT explode(array(1, 2))") == [(1,), (2,)]


def test_posexplode(spark):
    assert q(spark, "SELECT posexplode(array('a', 'b'))") == [(0, "a"), (1, "b")]


def test_explode_map(spark):
    assert q(spark, "SELECT explode(map('a', 1))") == [("a", 1)]


def test_inline(spark):
    assert q(spark, "SELECT inline(array(struct(1, 'a'), struct(2, 'b')))") == [(1, "a"), (2, "b")]


def test_stack(spark):
    assert q(spark, "SELECT stack(2, 1, 'a', 2, 'b')") == [(1, "a"), (2, "b")]


def test_lateral_subquery(spark):
    sql = "SELECT t.a, s.b FROM VALUES (1), (2) AS t(a), LATERAL (SELECT t.a * 10 AS b) s ORDER BY a"
    assert q(spark, sql) == [(1, 10), (2, 20)]


def test_pivot_sql(spark):
    sql = """SELECT * FROM (SELECT * FROM VALUES ('a', 'x', 1), ('a', 'y', 2), ('b', 'x', 3) AS t(k, c, v))
             PIVOT (sum(v) FOR c IN ('x', 'y')) ORDER BY k"""
    assert q(spark, sql) == [("a", 1, 2), ("b", 3, None)]


def test_unpivot_sql(spark):
    sql = """SELECT * FROM (SELECT 1 AS id, 10 AS a, 20 AS b)
             UNPIVOT (val FOR col IN (a, b)) ORDER BY col"""
    assert q(spark, sql) == [(1, "a", 10), (1, "b", 20)]


def test_tablesample(spark):
    assert len(q(spark, "SELECT * FROM range(100) TABLESAMPLE (5 ROWS)")) == 5


def test_star_except(spark):
    assert spark.sql("SELECT * EXCEPT (b) FROM VALUES (1, 2, 3) AS t(a, b, c)").columns == ["a", "c"]


def test_struct_star(spark):
    assert q(spark, "SELECT s.* FROM (SELECT named_struct('a', 1, 'b', 2) AS s)") == [(1, 2)]


def test_distinct_and_count_distinct(spark):
    sql = "SELECT count(DISTINCT v), count(v), count(*) FROM VALUES (1), (1), (NULL) AS t(v)"
    assert q(spark, sql) == [(1, 2, 3)]


def test_aggregate_filter_clause(spark):
    sql = "SELECT sum(v) FILTER (WHERE v > 1) FROM VALUES (1), (2), (3) AS t(v)"
    assert q(spark, sql) == [(5,)]


def test_parameterized_named(spark):
    assert q(spark, "SELECT :a + :b AS s", args={"a": 1, "b": 2}) == [(3,)]


def test_parameterized_positional(spark):
    assert q(spark, "SELECT ? * 2", args=[21]) == [(42,)]


def test_sql_with_dataframe_kwargs(spark):
    df = spark.createDataFrame([(1,), (2,)], "v int")
    assert q(spark, "SELECT sum(v) FROM {t}", t=df) == [(3,)]


def test_identifier_clause(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW ident_v AS SELECT 7 AS a")
    assert q(spark, "SELECT * FROM IDENTIFIER(:t)", args={"t": "ident_v"}) == [(7,)]


def test_hints_are_ignored(spark):
    assert q(spark, "SELECT /*+ BROADCAST(t) */ * FROM VALUES (1) AS t(a)") == [(1,)]


# --------------------------------------------------------------------------------------------
# DDL / DML / utility statements
# --------------------------------------------------------------------------------------------


def test_temp_view(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW v1 AS SELECT 1 AS a")
    assert q(spark, "SELECT * FROM v1") == [(1,)]
    spark.sql("DROP VIEW v1")
    assert not spark.catalog.tableExists("v1")


def test_global_temp_view(spark):
    spark.sql("CREATE OR REPLACE GLOBAL TEMP VIEW gv1 AS SELECT 1 AS a")
    assert q(spark, "SELECT * FROM global_temp.gv1") == [(1,)]


def test_create_table_insert_select(spark):
    spark.sql("DROP TABLE IF EXISTS t_ins")
    spark.sql("CREATE TABLE t_ins (id INT, name STRING) USING parquet")
    spark.sql("INSERT INTO t_ins VALUES (1, 'a'), (2, 'b')")
    spark.sql("INSERT INTO t_ins SELECT 3, 'c'")
    assert sorted(q(spark, "SELECT * FROM t_ins")) == [(1, "a"), (2, "b"), (3, "c")]
    spark.sql("INSERT OVERWRITE t_ins VALUES (9, 'z')")
    assert q(spark, "SELECT * FROM t_ins") == [(9, "z")]
    spark.sql("DROP TABLE t_ins")


def test_ctas(spark):
    spark.sql("DROP TABLE IF EXISTS t_ctas")
    spark.sql("CREATE TABLE t_ctas USING parquet AS SELECT 1 AS a, 'x' AS b")
    assert q(spark, "SELECT * FROM t_ctas") == [(1, "x")]
    spark.sql("DROP TABLE t_ctas")


def test_insert_by_column_list(spark):
    spark.sql("DROP TABLE IF EXISTS t_cols")
    spark.sql("CREATE TABLE t_cols (a INT, b STRING) USING parquet")
    spark.sql("INSERT INTO t_cols (b, a) VALUES ('x', 1)")
    assert q(spark, "SELECT a, b FROM t_cols") == [(1, "x")]
    spark.sql("DROP TABLE t_cols")


def test_create_drop_database(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS db_x")
    assert spark.catalog.databaseExists("db_x")
    spark.sql("DROP DATABASE db_x")
    assert not spark.catalog.databaseExists("db_x")


def test_use_database(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS db_use")
    spark.sql("USE db_use")
    try:
        assert spark.catalog.currentDatabase() == "db_use"
    finally:
        spark.sql("USE default")


def test_truncate_table(spark):
    spark.sql("DROP TABLE IF EXISTS t_trunc")
    spark.sql("CREATE TABLE t_trunc USING parquet AS SELECT 1 AS a")
    spark.sql("TRUNCATE TABLE t_trunc")
    assert q(spark, "SELECT * FROM t_trunc") == []
    spark.sql("DROP TABLE t_trunc")


def test_alter_table_rename(spark):
    spark.sql("DROP TABLE IF EXISTS t_ren_a")
    spark.sql("DROP TABLE IF EXISTS t_ren_b")
    spark.sql("CREATE TABLE t_ren_a USING parquet AS SELECT 1 AS a")
    spark.sql("ALTER TABLE t_ren_a RENAME TO t_ren_b")
    assert q(spark, "SELECT * FROM t_ren_b") == [(1,)]
    spark.sql("DROP TABLE t_ren_b")


def test_set_and_reset(spark):
    spark.sql("SET spark.sql.shuffle.partitions=5")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "5"
    spark.sql("RESET spark.sql.shuffle.partitions")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "200"


def test_set_shows_value(spark):
    spark.sql("SET spark.custom.x=1")
    assert q(spark, "SET spark.custom.x") == [("spark.custom.x", "1")]


def test_show_tables(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW show_me AS SELECT 1")
    names = [r.tableName for r in spark.sql("SHOW TABLES").collect()]
    assert "show_me" in names


def test_show_databases(spark):
    assert "default" in [r[0] for r in spark.sql("SHOW DATABASES").collect()]


def test_show_functions(spark):
    names = [r[0] for r in spark.sql("SHOW FUNCTIONS").collect()]
    assert "upper" in names and "abs" in names


def test_show_columns(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW show_cols AS SELECT 1 AS a, 2 AS b")
    assert [r[0] for r in spark.sql("SHOW COLUMNS IN show_cols").collect()] == ["a", "b"]


def test_describe(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW desc_v AS SELECT 1 AS a, 'x' AS b")
    assert q(spark, "DESCRIBE desc_v") == [("a", "int", None), ("b", "string", None)]


def test_describe_query(spark):
    assert q(spark, "DESCRIBE QUERY SELECT 1 AS a") == [("a", "int", None)]


def test_describe_function(spark):
    assert spark.sql("DESCRIBE FUNCTION upper").count() >= 1


def test_explain_statement(spark):
    out = q(spark, "EXPLAIN SELECT 1")
    assert len(out) == 1 and isinstance(out[0][0], str)


def test_cache_table_statement(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW cache_v AS SELECT 1 AS a")
    spark.sql("CACHE TABLE cache_v")
    spark.sql("UNCACHE TABLE cache_v")


def test_declare_variable(spark):
    spark.sql("DECLARE OR REPLACE VARIABLE myvar INT DEFAULT 5")
    assert q(spark, "SELECT myvar") == [(5,)]


def test_typed_literals(spark):
    r = q(
        spark,
        "SELECT DATE'2024-01-02' a, TIMESTAMP_NTZ'2024-01-02 03:04:05' b, X'0A0B' c, 1Y d, 2S e, 3L f,"
        " 1.5BD g, 1.5D h, 1.5F i",
    )[0]
    assert r[0] == datetime.date(2024, 1, 2)
    assert r[1] == datetime.datetime(2024, 1, 2, 3, 4, 5)
    assert r[2] == bytearray(b"\x0a\x0b")
    assert r[3:6] == (1, 2, 3)
    from decimal import Decimal

    assert r[6] == Decimal("1.5")


def test_interval_literal(spark):
    # (year-month intervals cannot be collected by the Python Connect client at all)
    assert q(spark, "SELECT INTERVAL '1' DAY") == [(datetime.timedelta(days=1),)]
    assert spark.sql("SELECT INTERVAL '2' YEAR").dtypes == [("INTERVAL '2' YEAR", "interval year")]


def test_duplicate_output_column_names(spark):
    # Spark allows duplicate names in a result set
    assert q(spark, "SELECT 1 AS a, 2 AS a") == [(1, 2)]
    assert spark.sql("SELECT 1.5BD, 1.5D").columns == ["1.5", "1.5"]


def test_string_escapes(spark):
    # adjacent string literals are concatenated in Spark: 'it' 's' -> its
    assert q(spark, r"SELECT 'a\tb', 'it''s', r'raw\n'") == [("a\tb", "its", "raw\\n")]


def test_backtick_identifiers(spark):
    assert spark.sql("SELECT 1 AS `weird name`").columns == ["weird name"]


def test_comments(spark):
    assert q(spark, "SELECT /* block */ 1 -- line\n") == [(1,)]


def test_multiple_statements_rejected_or_last(spark):
    with pytest.raises(Exception):
        spark.sql("SELECT 1; SELECT 2").collect()
