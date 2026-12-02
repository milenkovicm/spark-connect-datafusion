"""Error behaviour: exception classes, error conditions and ANSI semantics."""

import pytest
from pyspark.errors import (
    AnalysisException,
    ArithmeticException,
    NumberFormatException,
    ParseException,
    SparkRuntimeException,
)
from pyspark.errors.exceptions.base import PySparkException
from pyspark.sql import functions as F


def _raises(spark, sql, exc, condition=None):
    with pytest.raises(exc) as info:
        spark.sql(sql).collect()
    if condition is not None:
        assert info.value.getCondition() == condition, str(info.value)
    return info.value


def test_unresolved_column(spark):
    _raises(spark, "SELECT foo FROM (SELECT 1 AS a)", AnalysisException, "UNRESOLVED_COLUMN.WITH_SUGGESTION")


def test_unresolved_column_dataframe(spark):
    with pytest.raises(AnalysisException) as info:
        spark.createDataFrame([(1,)], "a int").select("b").collect()
    assert info.value.getCondition() == "UNRESOLVED_COLUMN.WITH_SUGGESTION"


def test_unresolved_function(spark):
    _raises(spark, "SELECT no_such_fn(1)", AnalysisException, "UNRESOLVED_ROUTINE")


def test_table_not_found(spark):
    _raises(spark, "SELECT * FROM no_such_table", AnalysisException, "TABLE_OR_VIEW_NOT_FOUND")


def test_parse_error(spark):
    _raises(spark, "SELEC 1", ParseException, "PARSE_SYNTAX_ERROR")


def test_wrong_arg_count(spark):
    _raises(spark, "SELECT upper()", AnalysisException, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION")


def test_datatype_mismatch(spark):
    _raises(spark, "SELECT array(1) + 1", AnalysisException)


def test_ansi_divide_by_zero(spark):
    _raises(spark, "SELECT 1 / 0", ArithmeticException, "DIVIDE_BY_ZERO")


def test_ansi_int_divide_by_zero(spark):
    _raises(spark, "SELECT 1 div 0", ArithmeticException, "DIVIDE_BY_ZERO")


def test_ansi_mod_by_zero(spark):
    _raises(spark, "SELECT 1 % 0", ArithmeticException, "DIVIDE_BY_ZERO")


def test_ansi_overflow(spark):
    _raises(spark, "SELECT 2147483647 + 1", ArithmeticException, "ARITHMETIC_OVERFLOW")


def test_ansi_cast_invalid(spark):
    _raises(spark, "SELECT cast('x' AS INT)", NumberFormatException, "CAST_INVALID_INPUT")


def test_ansi_cast_overflow(spark):
    _raises(spark, "SELECT cast(3000000000L AS INT)", ArithmeticException, "CAST_OVERFLOW")


def test_ansi_array_index_out_of_bounds(spark):
    _raises(spark, "SELECT element_at(array(1), 5)", SparkRuntimeException, "INVALID_ARRAY_INDEX_IN_ELEMENT_AT")


def test_ansi_map_key_missing(spark):
    _raises(spark, "SELECT element_at(map('a', 1), 'b')", Exception)


def test_ansi_invalid_date(spark):
    _raises(spark, "SELECT to_date('2024-02-30', 'yyyy-MM-dd')", Exception)


def test_non_ansi_mode_semantics(spark):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        r = spark.sql("SELECT 1 / 0, cast('x' AS INT), 2147483647 + 1, element_at(array(1), 5), size(NULL)").first()
        assert tuple(r) == (None, None, -2147483648, None, -1)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "true")


def test_assert_true_failure(spark):
    _raises(spark, "SELECT assert_true(false)", Exception)


def test_raise_error(spark):
    with pytest.raises(PySparkException, match="boom"):
        spark.sql("SELECT raise_error('boom')").collect()


def test_ambiguous_reference(spark):
    l = spark.createDataFrame([(1,)], "a int")
    r = spark.createDataFrame([(1,)], "a int")
    with pytest.raises(AnalysisException) as info:
        l.join(r, l.a == r.a).select("a").collect()
    assert info.value.getCondition() == "AMBIGUOUS_REFERENCE"


def test_error_in_dataframe_is_raised_lazily_on_action(spark):
    df = spark.createDataFrame([(1,)], "a int").select(F.col("zzz"))
    with pytest.raises(AnalysisException):
        df.columns


def test_session_survives_error(spark):
    with pytest.raises(Exception):
        spark.sql("SELECT no_such_fn()").collect()
    assert spark.sql("SELECT 1").first()[0] == 1


def test_error_has_sqlstate(spark):
    with pytest.raises(AnalysisException) as info:
        spark.sql("SELECT foo FROM (SELECT 1 AS a)").collect()
    assert info.value.getSqlState() == "42703"


def test_message_parameters(spark):
    with pytest.raises(AnalysisException) as info:
        spark.sql("SELECT foo FROM (SELECT 1 AS a)").collect()
    assert "objectName" in (info.value.getMessageParameters() or {})
