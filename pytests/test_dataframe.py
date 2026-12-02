"""DataFrame API: relation construction and transformations."""

import datetime
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pytest
from conftest import rows, sorted_rows
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --------------------------------------------------------------------------------------------
# Construction
# --------------------------------------------------------------------------------------------


def test_range_end(spark):
    assert rows(spark.range(3)) == [(0,), (1,), (2,)]


def test_range_start_end_step(spark):
    assert rows(spark.range(10, 0, -3)) == [(10,), (7,), (4,), (1,)]


def test_range_schema(spark):
    assert spark.range(1).schema == T.StructType([T.StructField("id", T.LongType(), False)])


def test_create_from_tuples_with_names(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["x", "y"])
    assert df.dtypes == [("x", "bigint"), ("y", "string")]
    assert rows(df) == [(1, "a"), (2, "b")]


def test_create_from_rows(spark):
    df = spark.createDataFrame([Row(a=1, b="x"), Row(a=2, b=None)])
    assert rows(df) == [(1, "x"), (2, None)]


def test_create_from_dicts(spark):
    df = spark.createDataFrame([{"a": 1, "b": 2.5}])
    assert sorted(df.columns) == ["a", "b"]


def test_create_from_pandas(spark):
    pdf = pd.DataFrame({"a": [1, 2], "b": ["x", "y"], "c": [1.5, None]})
    df = spark.createDataFrame(pdf)
    assert df.count() == 2
    assert rows(df)[1][2] is None


def test_create_from_arrow(spark):
    table = pa.table({"a": [1, 2], "b": ["x", "y"]})
    assert rows(spark.createDataFrame(table)) == [(1, "x"), (2, "y")]


def test_create_empty_with_schema(spark):
    df = spark.createDataFrame([], "a int, b string")
    assert df.count() == 0 and df.columns == ["a", "b"]


def test_create_all_types(spark):
    schema = T.StructType(
        [
            T.StructField("bool", T.BooleanType()),
            T.StructField("byte", T.ByteType()),
            T.StructField("short", T.ShortType()),
            T.StructField("int", T.IntegerType()),
            T.StructField("long", T.LongType()),
            T.StructField("float", T.FloatType()),
            T.StructField("double", T.DoubleType()),
            T.StructField("dec", T.DecimalType(10, 2)),
            T.StructField("str", T.StringType()),
            T.StructField("bin", T.BinaryType()),
            T.StructField("date", T.DateType()),
            T.StructField("ts", T.TimestampType()),
            T.StructField("ts_ntz", T.TimestampNTZType()),
            T.StructField("arr", T.ArrayType(T.IntegerType())),
            T.StructField("map", T.MapType(T.StringType(), T.IntegerType())),
            T.StructField("st", T.StructType([T.StructField("x", T.IntegerType())])),
            T.StructField("dti", T.DayTimeIntervalType()),
        ]
    )
    data = [
        (
            True,
            1,
            2,
            3,
            4,
            1.5,
            2.5,
            Decimal("3.14"),
            "s",
            bytearray(b"ab"),
            datetime.date(2024, 1, 2),
            datetime.datetime(2024, 1, 2, 3, 4, 5),
            datetime.datetime(2024, 1, 2, 3, 4, 5),
            [1, 2],
            {"k": 1},
            Row(x=7),
            datetime.timedelta(days=1, seconds=3),
        )
    ]
    df = spark.createDataFrame(data, schema)
    assert df.schema == schema
    assert rows(df) == [tuple(data[0])]


def test_create_nested(spark):
    df = spark.createDataFrame(
        [([{"a": [1, 2]}], {"k": [Row(z=1)]})], "x array<map<string, array<int>>>, y map<string, array<struct<z: int>>>"
    )
    r = df.first()
    assert r.x == [{"a": [1, 2]}] and r.y["k"][0].z == 1


# --------------------------------------------------------------------------------------------
# Projection and filters
# --------------------------------------------------------------------------------------------


def test_select_and_alias(people):
    df = people.select("id", F.col("name").alias("n"), (F.col("age") + 1).alias("age1"))
    assert df.columns == ["id", "n", "age1"]
    assert rows(df.limit(1)) == [(1, "alice", 35)]


def test_select_star_and_col_access(people):
    assert people.select("*").columns == people.columns
    assert people.select(people["name"], people.age).columns == ["name", "age"]


def test_select_expr(people):
    df = people.selectExpr("id * 2 AS d", "upper(name)")
    assert df.columns == ["d", "upper(name)"]


def test_filter_variants(people):
    assert people.filter("age > 40").count() == 2
    assert people.filter(F.col("age") > 40).count() == 2
    assert people.where(people.dept.isin("eng", "hr")).count() == 3
    assert people.filter(F.col("age").isNull()).count() == 1
    assert people.filter(F.col("name").like("%a%")).count() == 3
    assert people.filter(F.col("name").rlike("^[ab]")).count() == 2
    assert people.filter(F.col("name").startswith("c")).count() == 1
    assert people.filter(F.col("age").between(30, 50)).count() == 2


def test_with_column(people):
    df = people.withColumn("x", F.lit(1)).withColumn("id", F.col("id") * 10)
    assert df.columns == people.columns + ["x"]
    assert rows(df.select("id").limit(1)) == [(10,)]


def test_with_columns(people):
    df = people.withColumns({"a": F.lit(1), "b": F.col("id") + 1})
    assert df.columns[-2:] == ["a", "b"]


def test_with_column_renamed(people):
    assert people.withColumnRenamed("name", "n").columns[1] == "n"
    assert people.withColumnsRenamed({"id": "i", "age": "a"}).columns[:3] == ["i", "name", "a"]


def test_drop(people):
    assert people.drop("salary", "dept").columns == ["id", "name", "age"]
    assert people.drop(people.age).columns == ["id", "name", "dept", "salary"]
    assert people.drop("nonexistent").columns == people.columns


def test_to_df(people):
    assert people.toDF("a", "b", "c", "d", "e").columns == ["a", "b", "c", "d", "e"]


def test_col_regex(people):
    assert people.select(people.colRegex("`(id|name)`")).columns == ["id", "name"]


def test_metadata_column(spark):
    df = spark.createDataFrame([(1,)], "a int")
    df2 = df.withMetadata("a", {"comment": "hello"})
    assert df2.schema["a"].metadata == {"comment": "hello"}


def test_transform(people):
    assert people.transform(lambda d: d.select("id")).columns == ["id"]


def test_struct_field_access(spark):
    df = spark.createDataFrame([(Row(a=1, b=Row(c="x")),)], "s struct<a: int, b: struct<c: string>>")
    assert rows(df.select("s.a", "s.b.c", F.col("s")["a"], df.s.b.c)) == [(1, "x", 1, "x")]


def test_with_field_drop_fields(spark):
    df = spark.createDataFrame([(Row(a=1, b=2),)], "s struct<a: int, b: int>")
    r = df.select(F.col("s").withField("c", F.lit(3)).dropFields("a").alias("s")).first()
    assert r.s.asDict() == {"b": 2, "c": 3}


def test_array_map_access(spark):
    df = spark.createDataFrame([([1, 2, 3], {"k": "v"})], "a array<int>, m map<string, string>")
    assert rows(df.select(F.col("a")[1], F.col("a").getItem(0), F.col("m")["k"], df.m.getItem("k"))) == [
        (2, 1, "v", "v")
    ]


# --------------------------------------------------------------------------------------------
# Sorting, limits, sets
# --------------------------------------------------------------------------------------------


def test_sort_variants(people):
    assert [r.id for r in people.orderBy(F.desc("salary")).collect()] == [3, 1, 5, 2, 4]
    assert [r.id for r in people.orderBy(F.col("salary").desc_nulls_first()).collect()] == [4, 3, 1, 5, 2]
    assert [r.id for r in people.sort("dept", F.col("id").desc()).collect()] == [2, 1, 5, 4, 3]
    assert [r.id for r in people.orderBy(["dept", "id"], ascending=[False, True]).collect()] == [3, 4, 5, 1, 2]


def test_sort_within_partitions(people):
    assert people.sortWithinPartitions("id").count() == 5


def test_limit_offset_tail(people):
    ordered = people.orderBy("id")
    assert [r.id for r in ordered.limit(2).collect()] == [1, 2]
    assert [r.id for r in ordered.offset(3).collect()] == [4, 5]
    assert [r.id for r in ordered.tail(2)] == [4, 5]


def test_actions(people):
    ordered = people.orderBy("id")
    assert ordered.first().id == 1
    assert ordered.head().id == 1
    assert [r.id for r in ordered.head(2)] == [1, 2]
    assert [r.id for r in ordered.take(2)] == [1, 2]
    assert people.count() == 5
    assert people.isEmpty() is False
    assert people.filter("id > 100").isEmpty() is True


def test_columns_dtypes(people):
    assert people.dtypes == [
        ("id", "int"),
        ("name", "string"),
        ("age", "int"),
        ("dept", "string"),
        ("salary", "double"),
    ]


def test_distinct_drop_duplicates(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a"), (1, "b")], "x int, y string")
    assert df.distinct().count() == 2
    assert df.dropDuplicates(["x"]).count() == 1
    assert df.drop_duplicates().count() == 2


def test_drop_duplicates_within_watermark_batch(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a")], "x int, y string")
    assert df.dropDuplicatesWithinWatermark().count() == 1


def test_union_variants(spark):
    a = spark.createDataFrame([(1, "a")], "x int, y string")
    b = spark.createDataFrame([("b", 2)], "y string, x int")
    c = spark.createDataFrame([(3,)], "x int")
    assert rows(a.union(a)) == [(1, "a"), (1, "a")]
    assert sorted_rows(a.unionByName(b)) == [(1, "a"), (2, "b")]
    assert sorted_rows(a.unionByName(c, allowMissingColumns=True)) == [(1, "a"), (3, None)]


def test_intersect_except(spark):
    a = spark.createDataFrame([(1,), (1,), (2,), (3,)], "x int")
    b = spark.createDataFrame([(1,), (3,), (3,)], "x int")
    assert sorted_rows(a.intersect(b)) == [(1,), (3,)]
    assert sorted_rows(a.intersectAll(b)) == [(1,), (3,)]
    assert sorted_rows(a.subtract(b)) == [(2,)]
    assert sorted_rows(a.exceptAll(b)) == [(1,), (2,)]


def test_sample(spark):
    df = spark.createDataFrame([(i,) for i in range(1000)], "x int")
    n = df.sample(fraction=0.5, seed=42).count()
    assert 350 < n < 650
    assert df.sample(withReplacement=True, fraction=0.1, seed=1).count() > 0


def test_random_split(spark):
    df = spark.createDataFrame([(i,) for i in range(1000)], "x int")
    a, b = df.randomSplit([0.5, 0.5], seed=7)
    assert a.count() + b.count() == 1000
    assert a.intersect(b).count() == 0


def test_repartition_coalesce(people):
    assert people.repartition(3).count() == 5
    assert people.repartition(3, "dept").count() == 5
    assert people.repartition("dept").count() == 5
    assert people.repartitionByRange(2, "id").count() == 5
    assert people.coalesce(1).count() == 5


def test_hint(people, spark):
    assert people.hint("broadcast").join(people.hint("shuffle_hash"), "id").count() == 5


def test_alias_and_self_join(people):
    a = people.alias("a")
    b = people.alias("b")
    df = a.join(b, F.col("a.id") == F.col("b.id") + 1).select("a.id", F.col("b.name"))
    assert sorted_rows(df)[0] == (2, "alice")


def test_melt_unpivot(spark):
    df = spark.createDataFrame([(1, 10, 20)], "id int, a int, b int")
    out = df.unpivot("id", ["a", "b"], "col", "val").orderBy("col")
    assert rows(out) == [(1, "a", 10), (1, "b", 20)]
    assert df.melt("id", None, "col", "val").count() == 2


def test_transpose(spark):
    df = spark.createDataFrame([("x", 1, 2), ("y", 3, 4)], "k string, a int, b int")
    t = df.transpose()
    assert t.columns == ["key", "x", "y"]


def test_explode_dataframe(spark):
    df = spark.createDataFrame([(1, [1, 2]), (2, [])], "id int, a array<int>")
    assert df.select("id", F.explode("a")).count() == 2
    assert df.select("id", F.explode_outer("a")).count() == 3
    assert rows(df.select(F.posexplode("a")).limit(1)) == [(0, 1)]


def test_inline_dataframe(spark):
    df = spark.createDataFrame([([Row(a=1, b="x")],)], "s array<struct<a: int, b: string>>")
    assert rows(df.select(F.inline("s"))) == [(1, "x")]


def test_observe(spark):
    from pyspark.sql import Observation

    obs = Observation("o")
    df = spark.createDataFrame([(1,), (2,)], "x int").observe(obs, F.count(F.lit(1)).alias("c"))
    df.collect()
    assert obs.get == {"c": 2}


def test_cache_persist(people):
    from pyspark import StorageLevel

    assert people.cache().count() == 5
    assert people.persist(StorageLevel.MEMORY_ONLY).count() == 5
    people.unpersist()


def test_local_checkpoint(people):
    assert people.localCheckpoint().count() == 5


def test_to_json(people):
    first = people.orderBy("id").toJSON().first()
    assert first == '{"id":1,"name":"alice","age":34,"dept":"eng","salary":100.0}'


def test_to_pandas(people):
    pdf = people.orderBy("id").toPandas()
    assert list(pdf.columns) == people.columns
    assert pdf["name"].tolist() == ["alice", "bob", "carol", "dave", "eve"]


def test_to_arrow(people):
    table = people.toArrow()
    assert table.num_rows == 5


def test_to_local_iterator(people):
    assert len(list(people.toLocalIterator())) == 5


def test_foreach_not_needed_collect(people):
    assert len(people.collect()) == 5


def test_create_or_replace_temp_view(people, spark):
    people.createOrReplaceTempView("people_v")
    assert spark.table("people_v").count() == 5
    assert spark.sql("SELECT count(*) FROM people_v").first()[0] == 5


def test_create_global_temp_view(people, spark):
    people.createOrReplaceGlobalTempView("people_gv")
    assert spark.table("global_temp.people_gv").count() == 5


def test_select_after_join_by_df_reference(spark):
    l = spark.createDataFrame([(1, "a")], "id int, v string")
    r = spark.createDataFrame([(1, "b")], "id int, v string")
    j = l.join(r, l.id == r.id)
    assert rows(j.select(l.v, r.v)) == [("a", "b")]


def test_ambiguous_column_error(spark):
    l = spark.createDataFrame([(1, "a")], "id int, v string")
    r = spark.createDataFrame([(1, "b")], "id int, v string")
    with pytest.raises(Exception, match="(?i)ambiguous"):
        l.join(r, l.id == r.id).select("v").collect()


def test_case_insensitive_resolution(people):
    assert rows(people.select("ID", "Name").limit(1)) == [(1, "alice")]


def test_column_name_with_dot(spark):
    df = spark.createDataFrame([(1,)], "`a.b` int")
    assert rows(df.select("`a.b`")) == [(1,)]
