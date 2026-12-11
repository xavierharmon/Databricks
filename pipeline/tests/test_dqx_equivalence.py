"""Tier B (local Spark + DQX installed): does DQX flag EXACTLY the rows our engine flags, for every rule type we translate?

This is the test that makes the translations trustworthy. It builds a small table full of the cases that trip engines up (NULL, blank, whitespace,
boundary values, a NULL key, duplicate keys, a value missing from the parent) and, per rule type, compares our engine's own predicate
(dq_engine._add_flag) with the DQX check the adapter builds. The last test is the proof the comparison CAN fail: it feeds DQX a deliberately wrong
translation and expects `compare` to say `differ`.
Skipped where DQX is not installed (it is an optional extra, installed only in the Job environment `Dqx`).
"""
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("databricks.labs.dqx")
pytestmark = pytest.mark.spark

PIPELINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PIPELINE / "src"))
from helpers import require_local_spark                       # noqa: E402
from lib import dqx_adapter as A                              # noqa: E402
from lib import dqx_shadow as S                               # noqa: E402

COLS = "_row_id long, s string, n int, cat string, v double, a int, b int, k1 string, k2 int"
ROWS = [(0, "x", 1, "A", 5.0, 1, 2, "u", 1),
        (1, "", 2, "B", 0.5, 3, 2, "u", 1),
        (2, None, None, "C", 11.0, None, 5, "w", None),
        (3, "  ", 4, None, None, 2, 2, "y", 2),
        (4, "z", 5, "A", 10.0, 4, 9, "y", 2),
        (5, "z", 6, "B", 1.0, 1, 1, None, 3),
        (6, "q", 7, "A", 2.0, 1, 1, None, 3)]      # same key as row 5, and the key has a NULL: neither engine may call it a duplicate


def r(rule_type, columns, expression="", action="quarantine", rid=None):
    return {"rule_id": rid or f"T-{rule_type}", "layer": "silver", "table_name": "t", "rule_type": rule_type, "columns": columns,
            "expression": expression, "action": action, "description": f"{rule_type} test", "owner": "o", "active": "Y"}


CASES = [r("not_null", "s,n"), r("no_nulls", "*", "k2"), r("allowed_values", "cat", "'A','B'"), r("range", "v", "1 AND 10"),
         r("custom", "a,b", "a <= b"), r("unique_strict", "k1,k2"), r("referential", "cat", "dqxt.parent.code"),
         r("range", "v", "1 AND 10", action="warn", rid="T-range-warn")]


@pytest.fixture()
def env(spark):
    require_local_spark(spark)
    from databricks.labs.dqx.engine import DQEngine
    spark.sql("DROP SCHEMA IF EXISTS dqxt CASCADE")
    spark.sql("CREATE SCHEMA dqxt")
    spark.createDataFrame([("A",), ("B",)], "code string").write.saveAsTable("dqxt.parent")
    df = spark.createDataFrame(ROWS, COLS)
    yield spark, df, DQEngine(MagicMock(), spark=spark)
    spark.sql("DROP SCHEMA IF EXISTS dqxt CASCADE")


def _ids(flags, rule_id):
    return sorted(x["row_id"] for x in flags.where(f"rule_id = '{rule_id}'").collect())


@pytest.mark.parametrize("rule", CASES, ids=[c["rule_id"] for c in CASES])
def test_dqx_flags_exactly_the_rows_our_engine_flags(env, rule):
    spark, df, engine = env
    ours = S.ours_flags(spark, df, [rule])
    dqx, report = S.dqx_flags(spark, df, [rule], engine)
    assert report[0]["status"] == "translated"
    assert _ids(dqx, rule["rule_id"]) == _ids(ours, rule["rule_id"])


def test_the_cases_really_exercise_the_rules(env):
    """A table where nothing is flagged would make every equivalence test pass for the wrong reason. These are the rows each rule MUST flag."""
    spark, df, _ = env
    expected = {"T-not_null": [1, 2, 3], "T-no_nulls": [2, 3, 5, 6], "T-allowed_values": [2], "T-range": [1, 2], "T-custom": [1],
                "T-unique_strict": [0, 1, 3, 4], "T-referential": [2], "T-range-warn": [1, 2]}
    for rule in CASES:
        assert _ids(S.ours_flags(spark, df, [rule]), rule["rule_id"]) == expected[rule["rule_id"]], rule["rule_id"]


def test_run_entity_reports_agree_not_translated_and_counts_rows_after_dedupe(env):
    spark, df, engine = env
    from pyspark.sql import functions as F
    dup = df.unionByName(spark.createDataFrame([ROWS[0]], COLS).withColumn("_row_id", F.lit(99)))
    rules = CASES + [r("exact_duplicate", "*", "", "dedupe", rid="T-dedupe"), r("standardized", "s", "", "warn", rid="T-std"),
                     r("unique", "k1", "", "quarantine", rid="T-unique")]
    rows, summ = S.run_entity(spark, "run1", "silver", "t", dup, rules, engine)
    status = {x[4]: x[7] for x in rows}
    assert summ["rows_checked"] == 7                      # the exact copy was removed before either engine looked
    assert summ["differ"] == 0 and summ["agree"] == len(CASES)
    assert status["T-dedupe"] == status["T-std"] == status["T-unique"] == "not_translated"
    assert all(x[14] == A.DQX_VERSION for x in rows)


def test_the_comparison_can_fail_a_wrong_translation_is_reported_as_differ(env):
    """Same range rule, but DQX is given a WRONG upper bound (9 instead of 10): it flags the row with exactly 10, our engine does not.
    (Dropping the NULL guard would NOT be wrong: DQX does not flag a row whose condition evaluates to NULL, so the guard in the adapter is explicit, not required.)"""
    spark, df, engine = env
    rule = r("range", "v", "1 AND 10")
    ours = S.ours_flags(spark, df, [rule])
    wrong = [{"name": "T-range", "criticality": "error", "check": {"function": "sql_expression", "arguments": {"expression": "`v` IS NULL OR `v` BETWEEN 1 AND 9", "columns": ["v"]}},
              "user_metadata": {"rule_id": "T-range"}}]
    from pyspark.sql import functions as F
    out = engine.apply_checks_by_metadata(df, wrong)
    dqx = (out.select("_row_id", F.explode_outer("_errors").alias("x")).where("x IS NOT NULL")
           .select(F.col("_row_id").alias("row_id"), F.col("x.user_metadata")["rule_id"].alias("rule_id")).distinct())
    rows = S.compare(spark, ours, dqx, [{"rule_id": "T-range", "rule_type": "range", "action": "quarantine", "status": "translated", "reason": ""}],
                     7, "silver", "t", "run1")
    assert rows[0][7] == "differ" and rows[0][12] == 1 and rows[0][11] == 0     # DQX flags one more row (v = 10) than we do
