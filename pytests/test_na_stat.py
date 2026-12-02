"""DataFrame.na / DataFrame.stat / describe / summary."""

import pytest
from conftest import rows, sorted_rows


@pytest.fixture
def nulls(spark):
    return spark.createDataFrame(
        [(1, None, "a"), (None, 2.0, None), (3, 3.0, "c"), (None, None, None)],
        "i int, d double, s string",
    )


def test_fillna_scalar(nulls):
    out = rows(nulls.fillna(0).orderBy("d"))
    # 0 applies only to numeric columns
    assert all(r[0] is not None and r[1] is not None for r in out)
    assert any(r[2] is None for r in out)


def test_fillna_string(nulls):
    assert nulls.fillna("z").filter("s IS NULL").count() == 0
    assert nulls.fillna("z").filter("i IS NULL").count() == 2


def test_fillna_dict(nulls):
    out = nulls.fillna({"i": -1, "s": "?"})
    assert out.filter("i = -1").count() == 2
    assert out.filter("s = '?'").count() == 2


def test_fillna_subset(nulls):
    assert nulls.na.fill(0, subset=["i"]).filter("d IS NULL").count() == 2


def test_dropna(nulls):
    assert nulls.dropna().count() == 1
    assert nulls.dropna(how="all").count() == 3
    assert nulls.dropna(thresh=2).count() == 2
    assert nulls.dropna(subset=["i"]).count() == 2


def test_replace(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], "i int, s string")
    assert sorted_rows(df.replace("a", "z")) == [(1, "z"), (2, "b")]
    assert sorted(rows(df.replace({1: 10}))) == [(2, "b"), (10, "a")]
    assert sorted_rows(df.na.replace(["a", "b"], ["x", "y"], "s")) == [(1, "x"), (2, "y")]


def test_describe(spark):
    df = spark.createDataFrame([(1, "a"), (3, "b")], "i int, s string")
    out = {r.summary: (r.i, r.s) for r in df.describe().collect()}
    assert out["count"] == ("2", "2")
    assert out["mean"] == ("2.0", None)
    assert out["min"] == ("1", "a")
    assert out["max"] == ("3", "b")
    assert float(out["stddev"][0]) == pytest.approx(1.4142135623730951)


def test_summary(spark):
    df = spark.createDataFrame([(i,) for i in range(1, 101)], "i int")
    out = {r.summary: r.i for r in df.summary().collect()}
    assert list(out) == ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"]
    assert out["50%"] == "50"


def test_summary_custom(spark):
    df = spark.createDataFrame([(i,) for i in range(1, 11)], "i int")
    assert [r.summary for r in df.summary("min", "max", "count_distinct").collect()] == [
        "min",
        "max",
        "count_distinct",
    ]


def test_corr_cov(spark):
    df = spark.createDataFrame([(1, 2), (2, 4), (3, 6)], "a int, b int")
    assert df.corr("a", "b") == pytest.approx(1.0)
    assert df.cov("a", "b") == pytest.approx(2.0)
    assert df.stat.corr("a", "b", "pearson") == pytest.approx(1.0)


def test_approx_quantile(spark):
    df = spark.createDataFrame([(float(i),) for i in range(1, 101)], "v double")
    q = df.approxQuantile("v", [0.0, 0.5, 1.0], 0.0)
    assert q == [1.0, 50.0, 100.0]


def test_approx_quantile_multi(spark):
    df = spark.createDataFrame([(1.0, 2.0), (3.0, 4.0)], "a double, b double")
    assert len(df.approxQuantile(["a", "b"], [0.5], 0.01)) == 2


def test_crosstab(spark):
    df = spark.createDataFrame([(1, "x"), (1, "y"), (2, "x")], "a int, b string")
    ct = df.crosstab("a", "b")
    assert ct.columns == ["a_b", "x", "y"]
    assert sorted_rows(ct) == [("1", 1, 1), ("2", 1, 0)]


def test_freq_items(spark):
    df = spark.createDataFrame([(1,), (1,), (2,)], "a int")
    assert 1 in df.freqItems(["a"], 0.5).first()[0]


def test_sample_by(spark):
    df = spark.createDataFrame([(i % 2, i) for i in range(100)], "k int, v int")
    out = df.sampleBy("k", {0: 1.0, 1: 0.0}, seed=1)
    assert out.filter("k = 1").count() == 0
    assert out.filter("k = 0").count() == 50


def test_approx_quantile_exact_small(spark):
    df = spark.createDataFrame([(1,), (2,)], "a int")
    assert df.stat.approxQuantile("a", [0.5], 0.0) == [1.0]
