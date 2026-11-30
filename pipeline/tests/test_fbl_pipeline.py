"""Tier B (local only): the FBL pipeline end to end on a throwaway Spark.

Two promises that nothing else verifies:
  1. GOLDEN NUMBERS: the shipped FBL data produces exactly the numbers in tests/golden/golden.json (46 rejected rows; gold 8 / 31 / 53 rows;
     and the sum of every numeric gold column, so a wrong VALUE is caught as well as a wrong row count). The run ends in the intentional
     failure ("KICK BACK") only because rows were rejected, not because a step broke.
  2. WRITE-AUDIT-PUBLISH: a gold table that fails its audit never reaches published gold, whether the runner or a direct call to
     publish() is asked to publish it.
(tests/test_bypass_attempts.py maps what the audits can and cannot see.) These DROP the pipeline schemas first, so
helpers.require_local_spark refuses to run them on anything but a local-master session.
"""
import argparse
import shutil

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from helpers import fbl_base_args, fbl_landing, flat_definitions, load_golden, require_local_spark, reset_schemas, update_golden_or_skip   # noqa: E402
from lakehouse import runner                                                             # noqa: E402
from lakehouse.cli import add_common_args                                                # noqa: E402
from lakehouse.context import make_context                                              # noqa: E402
from lakehouse.contract_store import load_contracts                                      # noqa: E402
from lakehouse.errors import StageFailure                                                # noqa: E402
from lakehouse.stages import gold                                                        # noqa: E402
from lib import golden                                                                   # noqa: E402

GOLD_J = load_golden()["fbl"]
GOLD = GOLD_J["gold_rows"]


@pytest.fixture
def world(spark, pipeline_root, tmp_path):
    require_local_spark(spark)
    reset_schemas(spark)
    data = fbl_landing(pipeline_root, tmp_path / "data")
    defs = flat_definitions(pipeline_root, tmp_path / "definitions")
    return spark, fbl_base_args(pipeline_root, data, defs), tmp_path


def published(spark):
    return {t: sorted(map(tuple, spark.table(f"gold.{t}").collect())) for t in GOLD}


def step_status(spark, run_id):
    return {r.step: r.status for r in spark.table("governance.pipeline_step_log").where(f"run_id = '{run_id}'").collect()}


def test_fbl_golden_numbers_and_the_intentional_failure(world):
    spark, base, _ = world
    rc = runner.main(base + ["--stages", "bronze,silver,gold", "--run-id", "golden"], spark=spark)   # default: fail on rejects
    actual = {**golden.silver_snapshot(spark, "golden"), **golden.gold_snapshot(spark, list(GOLD))}
    update_golden_or_skip("fbl", actual)
    assert sum(actual["silver_rejected"].values()) == 46
    diffs = golden.diff({k: GOLD_J[k] for k in actual}, actual)
    assert not diffs, "the FBL results moved:\n  " + "\n  ".join(diffs)
    steps = step_status(spark, "golden")
    assert steps and all(s == "ok" for s in steps.values()), f"a step failed or was skipped: {steps}"
    assert rc == 1, "the run must end in failure (rejects), and ONLY because of the rejects (no step failed, checked above)"
    fam = {r.check_family: r.checks for r in spark.table("governance.v_check_summary").where("run_id = 'golden'").collect()}
    assert "unclassified" not in fam, f"a check type nobody has classified: {fam}"
    assert {"source_structure", "row_quality", "wap_audit"} <= set(fam), fam


def test_a_failed_gold_audit_never_reaches_published_gold(world, pipeline_root, tmp_path):
    spark, base, _ = world
    assert runner.main(base + ["--stages", "bronze,silver,gold", "--fail-on-rejects", "false", "--run-id", "good"], spark=spark) == 0
    before = published(spark)
    assert {t: len(r) for t, r in before.items()} == GOLD

    # A transform that duplicates every team: its audits (unique key, row-count reconcile) must fail.
    bad = tmp_path / "bad_transforms"
    shutil.copytree(pipeline_root / "transforms", bad)
    f = bad / "gold" / "dim_team.sql"
    sql = f.read_text().strip().rstrip(";")
    f.write_text(f"SELECT * FROM ({sql}) a UNION ALL SELECT * FROM ({sql}) b")

    # 1. through the runner
    rc = runner.main(base + ["--stages", "gold", "--entities", "dim_team", "--fail-on-rejects", "false", "--run-id", "bad",
                             "--transforms-dir", str(bad)], spark=spark)
    assert rc == 1
    steps = step_status(spark, "bad")
    assert steps["gold:dim_team"] == "failed" and steps["gold-publish"] == "skipped"
    violated = {r.rule_id for r in spark.table("governance.dq_rule_results").where("run_id = 'bad' AND layer = 'gold' AND violations > 0").collect()}
    assert violated, "no audit reported a violation: the test would pass without the audit ever running"
    assert spark.table("gold_stage.fbl_dim_team").count() == 2 * GOLD["fbl_dim_team"], "the bad table should be sitting in staging"
    assert published(spark) == before, "published gold changed after a failed audit"

    # 2. directly: publish() must not trust that 'an audit was recorded' means 'the audit passed'
    args = add_common_args(argparse.ArgumentParser()).parse_args(base + ["--run-id", "bad"])
    ctx = make_context(args, spark)
    ctx.product = "fbl"
    ctx.contracts = load_contracts(ctx.contracts_dir)
    with pytest.raises(StageFailure, match="refusing to publish"):
        gold.publish(ctx)
    assert published(spark) == before, "publish() copied a table whose audit failed"
