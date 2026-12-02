"""DataFrameReader / DataFrameWriter / table writes."""

import os

import pytest
from conftest import rows, sorted_rows
from pyspark.sql import functions as F
from pyspark.sql import types as T


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [(1, "a", 1.5, "x"), (2, "b", None, "y"), (3, None, 3.5, "x")],
        "id int, s string, d double, p string",
    )


@pytest.mark.parametrize("fmt", ["parquet", "json", "csv", "orc", "avro", "text"])
def test_roundtrip_format(spark, df, tmp_dir, fmt):
    path = os.path.join(tmp_dir, fmt)
    data = df.select(F.concat_ws("|", "id", "s").alias("v")) if fmt == "text" else df
    writer = data.write.format(fmt)
    if fmt == "csv":
        writer = writer.option("header", "true")
    writer.save(path)
    reader = spark.read.format(fmt)
    if fmt == "csv":
        reader = reader.option("header", "true").option("inferSchema", "true")
    back = reader.load(path)
    assert back.count() == 3
    if fmt in ("parquet", "orc", "avro"):
        assert back.schema == df.schema
        assert sorted_rows(back) == sorted_rows(df)


def test_parquet_shortcuts(spark, df, tmp_dir):
    df.write.parquet(tmp_dir + "/p")
    assert sorted_rows(spark.read.parquet(tmp_dir + "/p")) == sorted_rows(df)


def test_json_shortcuts(spark, df, tmp_dir):
    df.write.json(tmp_dir + "/j")
    back = spark.read.json(tmp_dir + "/j")
    # JSON schema inference: sorted field names, longs for integers
    assert back.columns == ["d", "id", "p", "s"]
    assert dict(back.dtypes)["id"] == "bigint"


def test_csv_options(spark, tmp_dir):
    path = os.path.join(tmp_dir, "in.csv")
    with open(path, "w") as f:
        f.write("a;b;c\n1;x;2024-01-02\n2;;2024-01-03\n")
    back = spark.read.options(header=True, sep=";", inferSchema=True).csv(path)
    assert back.dtypes == [("a", "int"), ("b", "string"), ("c", "date")]
    assert rows(back.orderBy("a"))[1][1] is None


def test_csv_without_header_default_names(spark, tmp_dir):
    path = os.path.join(tmp_dir, "nh.csv")
    with open(path, "w") as f:
        f.write("1,x\n2,y\n")
    back = spark.read.csv(path)
    assert back.columns == ["_c0", "_c1"]
    assert back.dtypes == [("_c0", "string"), ("_c1", "string")]


def test_read_with_schema(spark, tmp_dir):
    path = os.path.join(tmp_dir, "s.csv")
    with open(path, "w") as f:
        f.write("1,x\n2,y\n")
    back = spark.read.schema("n long, v string").csv(path)
    assert back.dtypes == [("n", "bigint"), ("v", "string")]
    assert sorted_rows(back) == [(1, "x"), (2, "y")]


def test_read_text(spark, tmp_dir):
    path = os.path.join(tmp_dir, "t.txt")
    with open(path, "w") as f:
        f.write("line1\nline2\n")
    back = spark.read.text(path)
    assert back.columns == ["value"]
    assert sorted_rows(back) == [("line1",), ("line2",)]


def test_read_multiline_json(spark, tmp_dir):
    path = os.path.join(tmp_dir, "m.json")
    with open(path, "w") as f:
        f.write('[{"a": 1}, {"a": 2}]')
    assert spark.read.option("multiLine", True).json(path).count() == 2


def test_read_glob_and_multiple_paths(spark, df, tmp_dir):
    df.write.parquet(tmp_dir + "/g1")
    df.write.parquet(tmp_dir + "/g2")
    assert spark.read.parquet(tmp_dir + "/g1", tmp_dir + "/g2").count() == 6
    assert spark.read.parquet(tmp_dir + "/g*").count() == 6


@pytest.mark.parametrize("mode", ["overwrite", "append", "ignore", "error"])
def test_save_modes(spark, df, tmp_dir, mode):
    path = tmp_dir + "/modes"
    df.write.parquet(path)
    if mode == "error":
        with pytest.raises(Exception):
            df.write.mode(mode).parquet(path)
        return
    df.write.mode(mode).parquet(path)
    expected = {"overwrite": 3, "append": 6, "ignore": 3}[mode]
    assert spark.read.parquet(path).count() == expected


def test_partition_by(spark, df, tmp_dir):
    path = tmp_dir + "/part"
    df.write.partitionBy("p").parquet(path)
    assert sorted(d for d in os.listdir(path) if d.startswith("p=")) == ["p=x", "p=y"]
    back = spark.read.parquet(path)
    assert sorted(back.columns) == sorted(df.columns)
    assert back.filter("p = 'x'").count() == 2


def test_partition_discovery_type_inference(spark, tmp_dir):
    path = tmp_dir + "/pd"
    spark.createDataFrame([(1, 2024)], "v int, year int").write.partitionBy("year").parquet(path)
    back = spark.read.parquet(path)
    assert dict(back.dtypes)["year"] == "int"


def test_write_compression_option(spark, df, tmp_dir):
    df.write.option("compression", "gzip").parquet(tmp_dir + "/gz")
    assert spark.read.parquet(tmp_dir + "/gz").count() == 3


def test_save_as_table(spark, df):
    spark.sql("DROP TABLE IF EXISTS sat")
    df.write.saveAsTable("sat")
    assert spark.table("sat").count() == 3
    df.write.mode("append").saveAsTable("sat")
    assert spark.table("sat").count() == 6
    df.write.mode("overwrite").saveAsTable("sat")
    assert spark.table("sat").count() == 3
    spark.sql("DROP TABLE sat")


def test_insert_into(spark, df):
    spark.sql("DROP TABLE IF EXISTS ins_into")
    df.limit(0).write.saveAsTable("ins_into")
    df.write.insertInto("ins_into")
    assert spark.table("ins_into").count() == 3
    df.write.insertInto("ins_into", overwrite=True)
    assert spark.table("ins_into").count() == 3
    spark.sql("DROP TABLE ins_into")


def test_write_to_v2(spark, df):
    spark.sql("DROP TABLE IF EXISTS w2")
    df.writeTo("w2").using("parquet").create()
    assert spark.table("w2").count() == 3
    df.writeTo("w2").append()
    assert spark.table("w2").count() == 6
    df.writeTo("w2").createOrReplace()
    assert spark.table("w2").count() == 3
    spark.sql("DROP TABLE w2")


def test_read_table_via_reader(spark, df):
    df.createOrReplaceTempView("reader_v")
    assert spark.read.table("reader_v").count() == 3


def test_sql_on_files(spark, df, tmp_dir):
    df.write.parquet(tmp_dir + "/sof")
    assert spark.sql(f"SELECT count(*) FROM parquet.`{tmp_dir}/sof`").first()[0] == 3


def test_read_nonexistent_path_error(spark, tmp_dir):
    with pytest.raises(Exception, match="(?i)PATH_NOT_FOUND|does not exist|not found"):
        spark.read.parquet(tmp_dir + "/nope").collect()


def test_complex_types_parquet(spark, tmp_dir):
    df = spark.createDataFrame(
        [([1, 2], {"a": 1}, (1, "x"))], "a array<int>, m map<string,int>, s struct<i: int, t: string>"
    )
    df.write.parquet(tmp_dir + "/cx")
    back = spark.read.parquet(tmp_dir + "/cx")
    assert back.schema == df.schema
    assert rows(back) == rows(df)


def test_write_json_options(spark, tmp_dir):
    df = spark.createDataFrame([(None, "a")], "x int, y string")
    df.coalesce(1).write.option("ignoreNullFields", "false").json(tmp_dir + "/jn")
    files = [f for f in os.listdir(tmp_dir + "/jn") if f.endswith(".json")]
    content = open(os.path.join(tmp_dir, "jn", files[0])).read()
    assert '"x":null' in content


def test_write_creates_success_marker(spark, df, tmp_dir):
    df.write.parquet(tmp_dir + "/succ")
    assert "_SUCCESS" in os.listdir(tmp_dir + "/succ")
