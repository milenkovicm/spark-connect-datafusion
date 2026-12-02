"""DataFrame joins."""

import pytest
from conftest import rows, sorted_rows
from pyspark.sql import functions as F


@pytest.fixture
def left(spark):
    return spark.createDataFrame([(1, "a"), (2, "b"), (3, None)], "id int, lv string")


@pytest.fixture
def right(spark):
    return spark.createDataFrame([(2, "B"), (3, "C"), (4, "D")], "id int, rv string")


@pytest.mark.parametrize(
    "how,expected",
    [
        ("inner", [(2, "b", "B"), (3, None, "C")]),
        ("left", [(1, "a", None), (2, "b", "B"), (3, None, "C")]),
        ("left_outer", [(1, "a", None), (2, "b", "B"), (3, None, "C")]),
        ("right", [(2, "b", "B"), (3, None, "C"), (4, None, "D")]),
        ("full", [(1, "a", None), (2, "b", "B"), (3, None, "C"), (4, None, "D")]),
        ("outer", [(1, "a", None), (2, "b", "B"), (3, None, "C"), (4, None, "D")]),
        ("left_semi", [(2, "b"), (3, None)]),
        ("semi", [(2, "b"), (3, None)]),
        ("left_anti", [(1, "a")]),
        ("anti", [(1, "a")]),
    ],
)
def test_join_using_column(left, right, how, expected):
    assert sorted_rows(left.join(right, "id", how)) == sorted(
        expected, key=lambda r: tuple((x is None, str(x)) for x in r)
    )


def test_join_on_expression_keeps_both_keys(left, right):
    df = left.join(right, left.id == right.id)
    assert df.columns == ["id", "lv", "id", "rv"]
    assert df.count() == 2


def test_join_on_multiple_conditions(left, right):
    df = left.join(right, [left.id == right.id, right.rv == "B"])
    assert rows(df.select(left.id)) == [(2,)]


def test_join_non_equi(left, right):
    assert left.join(right, left.id < right.id).count() == 6


def test_cross_join(left, right):
    assert left.crossJoin(right).count() == 9


def test_join_without_condition_is_cross(left, right):
    assert left.join(right).count() == 9


def test_join_null_safe(spark):
    a = spark.createDataFrame([(None,), (1,)], "k int")
    b = spark.createDataFrame([(None,), (1,)], "k int")
    assert a.join(b, a.k.eqNullSafe(b.k)).count() == 2
    assert a.join(b, a.k == b.k).count() == 1


def test_full_outer_using_coalesces_key(left, right):
    ids = sorted(r.id for r in left.join(right, "id", "full").collect())
    assert ids == [1, 2, 3, 4]


def test_three_way_join(spark, left, right):
    third = spark.createDataFrame([(2, True)], "id int, flag boolean")
    df = left.join(right, "id").join(third, "id")
    assert rows(df) == [(2, "b", "B", True)]


def test_join_then_filter_on_qualified(left, right):
    df = left.join(right, left.id == right.id, "left").filter(right.rv.isNull())
    assert rows(df.select(left.id)) == [(1,)]


def test_self_join_with_df_column(spark):
    df = spark.createDataFrame([(1, 2), (2, 3)], "a int, b int")
    other = df.alias("o")
    j = df.alias("d").join(other, F.col("d.b") == F.col("o.a"))
    assert rows(j.select("d.a", "o.b")) == [(1, 3)]


def test_join_with_broadcast(left, right):
    assert left.join(F.broadcast(right), "id").count() == 2


def test_lateral_join(spark, left):
    other = spark.createDataFrame([(10,), (20,)], "x int")
    df = left.lateralJoin(other.select((F.col("x") + F.col("id").outer()).alias("y")))
    assert sorted(r.y for r in df.collect()) == [11, 12, 13, 21, 22, 23]


def test_as_of_join(spark):
    trades = spark.createDataFrame([(1, 10), (5, 20)], "t int, px int")
    quotes = spark.createDataFrame([(0, 1), (4, 2)], "t int, q int")
    df = trades._joinAsOf(quotes, leftAsOfColumn="t", rightAsOfColumn="t")
    assert df.count() == 2
