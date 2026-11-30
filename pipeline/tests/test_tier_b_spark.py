"""Tier B: needs Spark. Start small; grow toward the golden numbers and WAP."""
import pytest

pytestmark = pytest.mark.spark


def test_spark_session_works(spark):
    assert spark.sql("select 1 as x").collect()[0]["x"] == 1


def test_decimal_money_is_exact(spark):
    # Why DECIMAL(12,2): floats drift, decimals don't.
    v = spark.sql("select cast(0.10 as decimal(12,2)) * 3 as t").collect()[0]["t"]
    assert str(v) == "0.30"


# The WAP and golden-number tests live in tests/test_fbl_pipeline.py (they run the real pipeline, local Spark only).
