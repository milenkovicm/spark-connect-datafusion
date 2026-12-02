"""DataFrame.show() output must match Spark byte for byte."""

import pytest


def _show(df, capsys, *args, **kwargs):
    df.show(*args, **kwargs)
    return capsys.readouterr().out


def test_show_basic(spark, capsys):
    out = _show(spark.sql("SELECT 1 AS a, 'x' AS b"), capsys)
    assert out == "+---+---+\n|  a|  b|\n+---+---+\n|  1|  x|\n+---+---+\n\n"


def test_show_null_and_types(spark, capsys):
    df = spark.sql(
        "SELECT NULL AS n, 1.5D AS d, true AS t, array(1, 2) AS arr, map('k', 1) AS m, named_struct('x', 1) AS s"
    )
    out = _show(df, capsys)
    assert out == (
        "+----+---+----+------+--------+---+\n"
        "|   n|  d|   t|   arr|       m|  s|\n"
        "+----+---+----+------+--------+---+\n"
        "|NULL|1.5|true|[1, 2]|{k -> 1}|{1}|\n"
        "+----+---+----+------+--------+---+\n\n"
    )


def test_show_truncate(spark, capsys):
    out = _show(spark.sql("SELECT repeat('x', 30) AS s"), capsys)
    assert "|xxxxxxxxxxxxxxxxx...|" in out


def test_show_no_truncate(spark, capsys):
    out = _show(spark.sql("SELECT repeat('x', 30) AS s"), capsys, truncate=False)
    assert "|" + "x" * 30 + "|" in out


def test_show_n_rows_footer(spark, capsys):
    out = _show(spark.sql("SELECT * FROM VALUES (1), (2), (3) AS t(a)"), capsys, 2)
    assert out.endswith("only showing top 2 rows\n\n")


def test_show_vertical(spark, capsys):
    out = _show(spark.sql("SELECT 1 AS a, 'x' AS b"), capsys, vertical=True)
    assert out == "-RECORD 0--\n a   | 1   \n b   | x   \n\n"


def test_show_timestamp_and_date(spark, capsys):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    out = _show(spark.sql("SELECT DATE'2024-01-02' AS d, TIMESTAMP'2024-01-02 03:04:05' AS t"), capsys)
    assert "|2024-01-02|2024-01-02 03:04:05|" in out


def test_show_doubles(spark, capsys):
    out = _show(spark.sql("SELECT 1e20D AS a, 0.1F AS b, cast('NaN' AS DOUBLE) AS c, 1.0D/3 AS d"), capsys)
    assert "|1.0E20|0.1|NaN|0.3333333333333333|" in out


def test_show_decimal(spark, capsys):
    out = _show(spark.sql("SELECT cast(1 AS DECIMAL(5,2)) AS d"), capsys)
    assert "|1.00|" in out


def test_show_binary(spark, capsys):
    out = _show(spark.sql("SELECT X'0A0B' AS b"), capsys)
    assert "|[0A 0B]|" in out


def test_repr_html(spark):
    spark.conf.set("spark.sql.repl.eagerEval.enabled", "true")
    try:
        html = spark.sql("SELECT 1 AS a")._repr_html_()
        assert "<table" in html
    finally:
        spark.conf.set("spark.sql.repl.eagerEval.enabled", "false")
