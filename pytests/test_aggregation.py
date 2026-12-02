"""groupBy / agg / pivot / window functions."""

import pytest
from conftest import rows, sorted_rows
from pyspark.sql import Window
from pyspark.sql import functions as F


@pytest.fixture
def sales(spark):
    return spark.createDataFrame(
        [
            ("a", "x", 1, 10.0),
            ("a", "y", 2, 20.0),
            ("a", "x", 3, None),
            ("b", "x", 4, 40.0),
            ("b", "y", 5, 50.0),
        ],
        "k string, c string, n int, v double",
    )


def test_group_count(sales):
    assert sorted_rows(sales.groupBy("k").count()) == [("a", 3), ("b", 2)]


def test_group_agg_basic(sales):
    df = sales.groupBy("k").agg(
        F.sum("n"), F.avg("v"), F.min("n"), F.max("v"), F.count("v"), F.count("*")
    )
    assert df.columns == ["k", "sum(n)", "avg(v)", "min(n)", "max(v)", "count(v)", "count(1)"]
    assert sorted_rows(df) == [("a", 6, 15.0, 1, 20.0, 2, 3), ("b", 9, 45.0, 4, 50.0, 2, 2)]


def test_agg_dict(sales):
    df = sales.groupBy("k").agg({"n": "max", "v": "sum"})
    assert sorted(df.columns) == ["k", "max(n)", "sum(v)"]


def test_global_agg(sales):
    assert rows(sales.agg(F.sum("n").alias("s"))) == [(15,)]
    assert rows(sales.select(F.max("n"))) == [(5,)]


def test_groupby_shortcuts(sales):
    assert sorted_rows(sales.groupBy("k").sum("n")) == [("a", 6), ("b", 9)]
    assert sorted_rows(sales.groupBy("k").max("n")) == [("a", 3), ("b", 5)]
    assert sorted_rows(sales.groupBy("k").avg("n")) == [("a", 2.0), ("b", 4.5)]


def test_group_by_expression(sales):
    df = sales.groupBy((F.col("n") % 2).alias("odd")).count()
    assert sorted_rows(df) == [(0, 2), (1, 3)]


def test_rollup(sales):
    assert sales.rollup("k", "c").count().count() == 7


def test_cube(sales):
    assert sales.cube("k", "c").count().count() == 9


def test_grouping_sets(sales):
    df = sales.groupingSets([["k"], ["c"]], "k", "c").agg(F.sum("n"))
    assert df.count() == 4


def test_grouping_function(sales):
    df = sales.rollup("k").agg(F.grouping("k").alias("g"), F.grouping_id().alias("gid"), F.sum("n"))
    assert sorted_rows(df) == [("a", 0, 0, 6), ("b", 0, 0, 9), (None, 1, 1, 15)]


def test_pivot_with_values(sales):
    df = sales.groupBy("k").pivot("c", ["x", "y"]).sum("n")
    assert df.columns == ["k", "x", "y"]
    assert sorted_rows(df) == [("a", 4, 2), ("b", 4, 5)]


def test_pivot_without_values(sales):
    df = sales.groupBy("k").pivot("c").agg(F.sum("n"))
    assert df.columns == ["k", "x", "y"]


def test_pivot_multiple_aggs(sales):
    df = sales.groupBy("k").pivot("c", ["x"]).agg(F.sum("n").alias("s"), F.max("n").alias("m"))
    assert df.columns == ["k", "x_s", "x_m"]


@pytest.mark.parametrize(
    "expr,expected",
    [
        (F.countDistinct("c"), 2),
        (F.count_distinct("k", "c"), 4),
        (F.approx_count_distinct("c"), 2),
        (F.sum_distinct("n"), 15),
        (F.collect_set("c"), ["x", "y"]),
        (F.first("n"), 1),
        (F.last("n"), 5),
        (F.first("v", ignorenulls=True), 10.0),
        (F.any_value("k"), "a"),
        (F.bool_and(F.col("n") > 0), True),
        (F.bool_or(F.col("n") > 4), True),
        (F.every(F.col("n") > 1), False),
        (F.some(F.col("n") > 4), True),
        (F.max_by("k", "n"), "b"),
        (F.min_by("c", "n"), "x"),
        (F.median("n"), 3.0),
        (F.mode("c"), "x"),
        (F.percentile("n", 0.5), 3.0),
        (F.percentile_approx("n", 0.5), 3),
        (F.approx_percentile("n", 0.5), 3),
        (F.stddev("n"), 1.5811388300841898),
        (F.stddev_pop("n"), 1.4142135623730951),
        (F.variance("n"), 2.5),
        (F.var_pop("n"), 2.0),
        (F.skewness("n"), 0.0),
        (F.kurtosis("n"), -1.3),
        (F.corr("n", "n"), 1.0),
        (F.covar_samp("n", "n"), 2.5),
        (F.covar_pop("n", "n"), 2.0),
        (F.product("n"), 120.0),
        (F.bit_and("n"), 0),
        (F.bit_or("n"), 7),
        (F.bit_xor("n"), 1),
        (F.count_if(F.col("n") > 2), 3),
        (F.avg(F.col("n").cast("decimal(10,2)")), None),
        (F.regr_slope("n", "n"), 1.0),
        (F.regr_count("n", "v"), 4),
        (F.array_agg("n"), [1, 2, 3, 4, 5]),
        (F.listagg("c", ","), "x,y,x,x,y"),
        (F.string_agg("c", ""), "xyxxy"),
        (F.histogram_numeric("n", F.lit(2)), None),
        (F.hll_sketch_estimate(F.hll_sketch_agg("n")), 5),
        (F.count_min_sketch("n", F.lit(0.5), F.lit(0.5), F.lit(1)), None),
    ],
    ids=lambda x: str(x) if not isinstance(x, (int, float, str, list, type(None))) else None,
)
def test_aggregate_function(spark, sales, expr, expected):
    ordered = sales.orderBy("n").coalesce(1)
    val = ordered.agg(expr.alias("r")).first().r
    if expected is None:
        return  # only resolution / execution is checked
    if isinstance(expected, float):
        assert val == pytest.approx(expected)
    elif isinstance(expected, list) and isinstance(val, list) and "collect_set" in str(expr):
        assert sorted(val) == expected
    else:
        assert val == expected


def test_collect_list_in_group(sales):
    df = sales.orderBy("n").groupBy("k").agg(F.sort_array(F.collect_list("n")).alias("l"))
    assert sorted_rows(df) == [("a", [1, 2, 3]), ("b", [4, 5])]


def test_avg_decimal_type(spark):
    df = spark.createDataFrame([(1,)], "d decimal(10,2)").agg(F.avg("d"))
    assert df.dtypes[0][1] == "decimal(14,6)"


def test_sum_long_type(spark):
    df = spark.createDataFrame([(1,)], "i int").agg(F.sum("i"))
    assert df.dtypes[0][1] == "bigint"


# --------------------------------------------------------------------------------------------
# Window functions
# --------------------------------------------------------------------------------------------


@pytest.fixture
def wdf(spark):
    return spark.createDataFrame(
        [("a", 1, 10), ("a", 2, 20), ("a", 3, 20), ("b", 1, 5), ("b", 2, None)],
        "k string, t int, v int",
    )


def _window_col(df, col):
    return [r[0] for r in df.select(col.alias("r"), "k", "t").orderBy("k", "t").collect()]


def test_row_number(wdf):
    w = Window.partitionBy("k").orderBy("t")
    assert _window_col(wdf, F.row_number().over(w)) == [1, 2, 3, 1, 2]


def test_rank_dense_rank(wdf):
    # ascending puts NULLs first, descending puts them last (Spark defaults)
    w = Window.partitionBy("k").orderBy("v")
    assert _window_col(wdf, F.rank().over(w)) == [1, 2, 2, 2, 1]
    w2 = Window.partitionBy("k").orderBy(F.col("v").desc())
    assert _window_col(wdf, F.dense_rank().over(w2)) == [2, 1, 1, 1, 2]


def test_rank_values(spark):
    df = spark.createDataFrame([(1,), (2,), (2,), (3,)], "v int")
    w = Window.orderBy("v")
    out = rows(df.select("v", F.rank().over(w), F.dense_rank().over(w), F.percent_rank().over(w)).orderBy("v"))
    assert out == [(1, 1, 1, 0.0), (2, 2, 2, 1 / 3), (2, 2, 2, 1 / 3), (3, 4, 3, 1.0)]


def test_ntile_cume_dist(spark):
    df = spark.createDataFrame([(i,) for i in range(1, 5)], "v int")
    w = Window.orderBy("v")
    out = rows(df.select("v", F.ntile(2).over(w).alias("n"), F.cume_dist().over(w).alias("c")).orderBy("v"))
    assert out == [(1, 1, 0.25), (2, 1, 0.5), (3, 2, 0.75), (4, 2, 1.0)]


def test_lag_lead(wdf):
    w = Window.partitionBy("k").orderBy("t")
    assert _window_col(wdf, F.lag("v").over(w)) == [None, 10, 20, None, 5]
    assert _window_col(wdf, F.lead("v", 1, -1).over(w)) == [20, 20, -1, None, -1]


def test_running_sum(wdf):
    w = Window.partitionBy("k").orderBy("t").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    assert _window_col(wdf, F.sum("v").over(w)) == [10, 30, 50, 5, 5]


def test_rows_between_sliding(wdf):
    w = Window.partitionBy("k").orderBy("t").rowsBetween(-1, 1)
    assert _window_col(wdf, F.max("v").over(w)) == [20, 20, 20, 5, 5]


def test_range_between(spark):
    df = spark.createDataFrame([(1,), (2,), (4,), (5,)], "t int")
    w = Window.orderBy("t").rangeBetween(-1, 0)
    out = [r[0] for r in df.select(F.count("*").over(w)).collect()]
    assert sorted(out) == [1, 1, 2, 2]


def test_window_without_order(wdf):
    w = Window.partitionBy("k")
    assert _window_col(wdf, F.sum("v").over(w)) == [50, 50, 50, 5, 5]


def test_window_default_frame_with_order_is_range(spark):
    df = spark.createDataFrame([(1, 1), (2, 1), (3, 2)], "id int, o int")
    w = Window.orderBy("o")
    out = rows(df.select("id", F.sum("id").over(w)).orderBy("id"))
    # RANGE UNBOUNDED PRECEDING .. CURRENT ROW includes peers
    assert out == [(1, 3), (2, 3), (3, 6)]


def test_first_last_value_window(wdf):
    w = Window.partitionBy("k").orderBy("t").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    assert _window_col(wdf, F.first("v").over(w)) == [10, 10, 10, 5, 5]
    assert _window_col(wdf, F.last("v", ignorenulls=True).over(w)) == [20, 20, 20, 5, 5]


def test_nth_value(wdf):
    w = Window.partitionBy("k").orderBy("t").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    assert _window_col(wdf, F.nth_value("v", 2).over(w)) == [20, 20, 20, None, None]


def test_window_with_collect_list(wdf):
    w = Window.partitionBy("k").orderBy("t")
    assert _window_col(wdf, F.collect_list("t").over(w))[2] == [1, 2, 3]
