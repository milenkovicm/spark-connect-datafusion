"""spark.catalog API."""

import pytest


@pytest.fixture
def table(spark):
    spark.sql("DROP TABLE IF EXISTS cat_t")
    spark.sql("CREATE TABLE cat_t (id INT COMMENT 'the id', name STRING) USING parquet")
    yield "cat_t"
    spark.sql("DROP TABLE IF EXISTS cat_t")


def test_current_catalog_and_database(spark):
    assert spark.catalog.currentCatalog() == "spark_catalog"
    assert spark.catalog.currentDatabase() == "default"


def test_list_catalogs(spark):
    assert "spark_catalog" in [c.name for c in spark.catalog.listCatalogs()]


def test_list_databases(spark):
    assert "default" in [d.name for d in spark.catalog.listDatabases()]


def test_database_exists(spark):
    assert spark.catalog.databaseExists("default")
    assert not spark.catalog.databaseExists("no_such_db")


def test_get_database(spark):
    assert spark.catalog.getDatabase("default").name == "default"


def test_set_current_database(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS cat_db")
    spark.catalog.setCurrentDatabase("cat_db")
    try:
        assert spark.catalog.currentDatabase() == "cat_db"
    finally:
        spark.catalog.setCurrentDatabase("default")


def test_list_tables(spark, table):
    spark.sql("CREATE OR REPLACE TEMP VIEW cat_tmp AS SELECT 1")
    tables = {t.name: t for t in spark.catalog.listTables()}
    assert "cat_t" in tables and "cat_tmp" in tables
    assert tables["cat_tmp"].isTemporary is True
    assert tables["cat_t"].isTemporary is False


def test_list_tables_pattern(spark, table):
    assert [t.name for t in spark.catalog.listTables(pattern="cat_t")] == ["cat_t"]


def test_table_exists(spark, table):
    assert spark.catalog.tableExists("cat_t")
    assert spark.catalog.tableExists("cat_t", "default")
    assert not spark.catalog.tableExists("nope")


def test_get_table(spark, table):
    t = spark.catalog.getTable("cat_t")
    assert t.name == "cat_t" and t.database == "default"


def test_list_columns(spark, table):
    cols = spark.catalog.listColumns("cat_t")
    assert [(c.name, c.dataType, c.nullable) for c in cols] == [
        ("id", "int", True),
        ("name", "string", True),
    ]
    assert cols[0].description == "the id"


def test_list_functions(spark):
    names = {f.name for f in spark.catalog.listFunctions()}
    assert {"abs", "upper", "count"} <= names


def test_function_exists(spark):
    assert spark.catalog.functionExists("upper")
    assert not spark.catalog.functionExists("no_such_function")


def test_get_function(spark):
    assert spark.catalog.getFunction("upper").name == "upper"


def test_drop_temp_view(spark):
    spark.sql("CREATE OR REPLACE TEMP VIEW drop_me AS SELECT 1")
    assert spark.catalog.dropTempView("drop_me") is True
    assert spark.catalog.dropTempView("drop_me") is False


def test_drop_global_temp_view(spark):
    spark.sql("CREATE OR REPLACE GLOBAL TEMP VIEW gdrop_me AS SELECT 1")
    assert spark.catalog.dropGlobalTempView("gdrop_me") is True


def test_create_table_api(spark, tmp_dir):
    spark.sql("DROP TABLE IF EXISTS cat_created")
    spark.createDataFrame([(1,)], "a int").write.parquet(tmp_dir + "/ext")
    df = spark.catalog.createTable("cat_created", path=tmp_dir + "/ext", source="parquet")
    assert df.count() == 1
    spark.sql("DROP TABLE cat_created")


def test_create_table_with_schema(spark):
    from pyspark.sql import types as T

    spark.sql("DROP TABLE IF EXISTS cat_schema")
    spark.catalog.createTable(
        "cat_schema", schema=T.StructType([T.StructField("a", T.IntegerType())]), source="parquet"
    )
    assert spark.table("cat_schema").columns == ["a"]
    spark.sql("DROP TABLE cat_schema")


def test_cache_api(spark, table):
    spark.catalog.cacheTable("cat_t")
    assert spark.catalog.isCached("cat_t") is True
    spark.catalog.uncacheTable("cat_t")
    assert spark.catalog.isCached("cat_t") is False
    spark.catalog.clearCache()


def test_refresh(spark, table):
    spark.catalog.refreshTable("cat_t")
    spark.catalog.refreshByPath("/tmp")


def test_recover_partitions(spark, table):
    spark.catalog.recoverPartitions("cat_t")


def test_drop_table_sql(spark):
    spark.sql("CREATE TABLE IF NOT EXISTS cat_drop (a INT) USING parquet")
    spark.sql("DROP TABLE cat_drop")
    assert not spark.catalog.tableExists("cat_drop")


def test_table_in_other_database(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS cat_db2")
    spark.sql("CREATE TABLE IF NOT EXISTS cat_db2.t (a INT) USING parquet")
    assert spark.catalog.tableExists("t", "cat_db2")
    # listTables(db) also returns session temp views, so only look at permanent tables
    assert [t.name for t in spark.catalog.listTables("cat_db2") if not t.isTemporary] == ["t"]
    spark.sql("DROP TABLE cat_db2.t")
    spark.sql("DROP DATABASE cat_db2")
