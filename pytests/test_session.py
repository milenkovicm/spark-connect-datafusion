"""Session level RPCs: version, config, analyze, interrupt, session lifecycle."""

import pytest
from pyspark.sql import types as T


def test_version(spark):
    import pyspark

    assert spark.version.split(".")[:2] == pyspark.__version__.split(".")[:2]


def test_conf_get_default(spark):
    assert spark.conf.get("spark.sql.session.timeZone")


def test_conf_set_get_unset(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "7"
    spark.conf.unset("spark.sql.shuffle.partitions")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "200"


def test_conf_get_with_default(spark):
    assert spark.conf.get("spark.custom.does.not.exist", "fallback") == "fallback"


def test_conf_custom_key(spark):
    spark.conf.set("spark.custom.key", "v")
    assert spark.conf.get("spark.custom.key") == "v"


def test_conf_get_all(spark):
    conf = spark.conf.getAll
    assert "spark.sql.session.timeZone" in conf


def test_conf_is_modifiable(spark):
    assert spark.conf.isModifiable("spark.sql.shuffle.partitions") is True


def test_ansi_enabled_by_default(spark):
    # Spark 4.x enables ANSI mode by default.
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"


def test_analyze_schema(spark):
    df = spark.sql("SELECT 1 AS a, 'x' AS b, CAST(1.5 AS DOUBLE) AS c")
    assert df.schema == T.StructType(
        [
            T.StructField("a", T.IntegerType(), False),
            T.StructField("b", T.StringType(), False),
            T.StructField("c", T.DoubleType(), False),
        ]
    )


def test_analyze_tree_string(spark, capsys):
    spark.sql("SELECT 1 AS a").printSchema()
    assert "a: integer (nullable = false)" in capsys.readouterr().out


def test_analyze_explain(spark, capsys):
    spark.sql("SELECT 1 AS a").explain()
    assert capsys.readouterr().out.strip()


def test_analyze_explain_extended(spark, capsys):
    spark.sql("SELECT 1 AS a").explain(extended=True)
    out = capsys.readouterr().out
    assert "Logical Plan" in out or "logical_plan" in out


def test_analyze_is_local(spark):
    assert isinstance(spark.sql("SELECT 1").isLocal(), bool)


def test_analyze_is_streaming(spark):
    assert spark.sql("SELECT 1").isStreaming is False


def test_analyze_input_files(spark, tmp_dir):
    spark.createDataFrame([(1,)], "a int").write.parquet(tmp_dir + "/p")
    files = spark.read.parquet(tmp_dir + "/p").inputFiles()
    assert files and all(".parquet" in f for f in files)


def test_same_semantics(spark):
    a = spark.sql("SELECT 1 AS a")
    assert a.sameSemantics(spark.sql("SELECT 1 AS a"))


def test_semantic_hash(spark):
    assert isinstance(spark.sql("SELECT 1 AS a").semanticHash(), int)


def test_ddl_parse(spark):
    # createDataFrame with a DDL string triggers the DDLParse analyze request.
    df = spark.createDataFrame([], "a int, b array<string>, c map<string, struct<x: double>>")
    assert df.schema["b"].dataType == T.ArrayType(T.StringType())
    assert df.schema["c"].dataType == T.MapType(
        T.StringType(), T.StructType([T.StructField("x", T.DoubleType())])
    )


def test_new_session_isolates_temp_views(spark):
    spark.createDataFrame([(1,)], "a int").createOrReplaceTempView("iso_view")
    other = spark.newSession()
    assert other.catalog.tableExists("iso_view") is False
    assert spark.catalog.tableExists("iso_view") is True


def test_interrupt_all(spark):
    assert isinstance(spark.interruptAll(), list)


def test_interrupt_tag(spark):
    spark.addTag("my-tag")
    try:
        assert spark.getTags() == {"my-tag"}
        assert isinstance(spark.interruptTag("my-tag"), list)
    finally:
        spark.clearTags()


def test_large_result_streams_in_batches(spark):
    df = spark.sql("SELECT id, repeat('x', 100) AS s FROM range(200000)")
    assert df.count() == 200000
    assert len(df.collect()) == 200000


def test_add_artifact_unsupported_is_clean(spark, tmp_path):
    p = tmp_path / "a.py"
    p.write_text("x = 1\n")
    with pytest.raises(Exception):
        spark.addArtifacts(str(p), pyfile=True)
