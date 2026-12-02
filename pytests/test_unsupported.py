"""Features the README lists as unsupported.

These tests do not expect the feature to work. They check that the server rejects it with a
clean error and stays usable afterwards (no hang, no crash, no dropped session). If one of them
starts to *pass the feature*, the README is out of date.
"""

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

pytestmark = pytest.mark.unsupported


def _clean_failure(spark, fn):
    with pytest.raises(Exception) as info:
        fn()
    # the session must still be healthy
    assert spark.sql("SELECT 1").first()[0] == 1
    return info.value


def test_python_udf(spark):
    plus_one = F.udf(lambda x: x + 1, T.IntegerType())
    _clean_failure(spark, lambda: spark.createDataFrame([(1,)], "a int").select(plus_one("a")).collect())


def test_pandas_udf(spark):
    import pandas as pd

    @F.pandas_udf("long")
    def plus_one(s: pd.Series) -> pd.Series:
        return s + 1

    _clean_failure(spark, lambda: spark.createDataFrame([(1,)], "a long").select(plus_one("a")).collect())


def test_map_in_pandas(spark):
    _clean_failure(
        spark,
        lambda: spark.createDataFrame([(1,)], "a long").mapInPandas(lambda it: it, "a long").collect(),
    )


def test_apply_in_pandas(spark):
    _clean_failure(
        spark,
        lambda: spark.createDataFrame([(1,)], "a long")
        .groupBy("a")
        .applyInPandas(lambda pdf: pdf, "a long")
        .collect(),
    )


def test_register_udf_sql(spark):
    _clean_failure(spark, lambda: spark.udf.register("plus1", lambda x: x + 1, "int"))


def test_udtf(spark):
    from pyspark.sql.functions import udtf

    @udtf(returnType="x int")
    class Gen:
        def eval(self, n: int):
            for i in range(n):
                yield (i,)

    _clean_failure(spark, lambda: Gen(F.lit(2)).collect())


def test_streaming_read(spark):
    _clean_failure(spark, lambda: spark.readStream.format("rate").load().writeStream.format("console").start())


def test_checkpoint(spark):
    _clean_failure(spark, lambda: spark.createDataFrame([(1,)], "a int").checkpoint().collect())


def test_delta_format(spark, tmp_dir):
    _clean_failure(spark, lambda: spark.createDataFrame([(1,)], "a int").write.format("delta").save(tmp_dir))


def test_variant_type(spark):
    _clean_failure(spark, lambda: spark.sql("SELECT parse_json('{\"a\": 1}')").collect())


def test_ml_relation(spark):
    try:
        from pyspark.ml.feature import VectorAssembler
    except ImportError:
        pytest.skip("pyspark.ml not available")
    df = spark.createDataFrame([(1.0, 2.0)], "a double, b double")
    _clean_failure(spark, lambda: VectorAssembler(inputCols=["a", "b"], outputCol="v").transform(df).collect())
