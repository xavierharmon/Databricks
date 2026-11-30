"""Tier B (local only, SLOW): the tix pipeline end to end on a throwaway Spark, on the seed-7 fixture.

  * golden numbers for tix AND fbl (tix.silver.participant depends on fbl.silver.team, so both products run together), including the
    business KPIs you recorded from the workspace: fee revenue 26,846.06, owned-inventory profit 3,112.75, total earnings 29,958.81;
  * the write-audit-publish drill on a tix gold table.
About 3 minutes. Run it with:  python -m pytest -m slow     (skip it with:  -m "spark and not slow")
"""
import argparse
import shutil
import subprocess
import sys

import pytest

pytest.importorskip("pyspark")
pytestmark = [pytest.mark.spark, pytest.mark.slow]

from helpers import fbl_landing, flat_definitions, load_golden, require_local_spark, reset_schemas, update_golden_or_skip   # noqa: E402
from lakehouse import runner                                                             # noqa: E402
from lakehouse.cli import add_common_args                                                # noqa: E402
from lakehouse.context import make_context                                              # noqa: E402
from lakehouse.contract_store import load_contracts                                      # noqa: E402
from lakehouse.errors import StageFailure                                                # noqa: E402
from lakehouse.stages import gold                                                        # noqa: E402
from lib import golden                                                                   # noqa: E402

G = load_golden()


def kpis(spark):
    r = spark.table("gold.tix_fact_ticket_transfer").selectExpr(
        "CAST(sum(fee_total) AS STRING) f", "CAST(sum(owned_inventory_profit) AS STRING) p",
        "CAST(sum(fee_total) + sum(owned_inventory_profit) AS STRING) e").first()
    return {"fee_revenue": r.f, "owned_inventory_profit": r.p, "total_earnings": r.e}


@pytest.fixture(scope="module")
def lab(spark, pipeline_root, tmp_path_factory):
    require_local_spark(spark)
    tools = pipeline_root / "tools"
    if not (tools / "generate_tix_data.py").exists():
        pytest.skip("tools/ not present: the tix generator is not part of the synced Volume")
    reset_schemas(spark)
    tmp = tmp_path_factory.mktemp("tix")
    gen = tmp / "generated"
    subprocess.run([sys.executable, str(tools / "generate_tix_data.py"), "--out", str(gen), "--seed", "7"], check=True, capture_output=True)
    data = fbl_landing(pipeline_root, tmp / "data")
    subprocess.run([sys.executable, str(tools / "stage_landing.py"), "--src", str(gen), "--dst", str(data / "tix"), "--through", "6", "--reset"],
                   check=True, capture_output=True)
    defs = flat_definitions(pipeline_root, tmp / "definitions")
    base = ["--catalog", "t", "--pipeline-root", str(pipeline_root), "--data-root", str(data), "--product", "fbl,tix",
            "--local-mode", "--definitions-dir", str(defs), "--fail-on-rejects", "false"]
    rc = runner.main(base + ["--stages", "bronze,silver,gold", "--run-id", "tix-golden"], spark=spark)
    assert rc == 0, "the fbl+tix pipeline did not complete"
    return spark, base, pipeline_root, tmp


def test_tix_and_fbl_golden_numbers(lab):
    spark, *_ = lab
    silver = golden.silver_snapshot(spark, "tix-golden")
    for product in ("fbl", "tix"):
        exp = G[product]
        actual = {"silver_rejected": {t: silver["silver_rejected"][t] for t in exp["silver_rejected"]},
                  "silver_rows_out": {t: silver["silver_rows_out"][t] for t in exp["silver_rows_out"]},
                  **golden.gold_snapshot(spark, list(exp["gold_rows"]))}
        if product == "tix":
            actual["kpis"] = kpis(spark)
        update_golden_or_skip(product, actual)
        diffs = golden.diff({k: exp[k] for k in actual}, actual)
        assert not diffs, f"{product} results moved:\n  " + "\n  ".join(diffs)


def test_the_recorded_business_numbers(lab):
    """The numbers first recorded from the Databricks workspace, independent of golden.json."""
    spark, *_ = lab
    assert kpis(spark) == {"fee_revenue": "26846.06", "owned_inventory_profit": "3112.75", "total_earnings": "29958.81"}
    assert spark.table("silver.tix_ticket_transaction").count() == 2319
    ops = spark.table("gold.tix_fact_order_payment_status")
    assert ops.selectExpr("sum(closed_ever)", "sum(closed_now)", "sum(is_plan)").first() == (620, 619, 300)


def test_a_failed_tix_gold_audit_never_reaches_published_gold(lab):
    spark, base, root, tmp = lab
    table = "tix_dim_event"
    before = sorted(map(tuple, spark.table(f"gold.{table}").collect()))
    bad = tmp / "bad_transforms"
    shutil.copytree(root / "transforms", bad)
    f = bad / "gold" / "dim_event.sql"
    sql = f.read_text().strip().rstrip(";")
    f.write_text(f"SELECT * FROM ({sql}) a UNION ALL SELECT * FROM ({sql}) b")
    # --steps, not --stages/--entities: in a two-product run the latter also selects fbl:gold-publish, which has nothing audited in this run.
    rc = runner.main(base + ["--steps", "tix:gold:dim_event,tix:gold-publish", "--run-id", "tix-bad", "--transforms-dir", str(bad)], spark=spark)
    assert rc == 1
    steps = {r.step: r.status for r in spark.table("governance.pipeline_step_log").where("run_id = 'tix-bad'").collect()}
    assert steps["tix:gold:dim_event"] == "failed" and steps["tix:gold-publish"] == "skipped", steps
    assert spark.table("governance.dq_rule_results").where("run_id = 'tix-bad' AND layer = 'gold' AND violations > 0").count() > 0
    assert sorted(map(tuple, spark.table(f"gold.{table}").collect())) == before
    args = add_common_args(argparse.ArgumentParser()).parse_args(base + ["--run-id", "tix-bad"])
    ctx = make_context(args, spark)
    ctx.product = "tix"
    ctx.contracts = load_contracts(ctx.contracts_dir)
    with pytest.raises(StageFailure, match="refusing to publish"):
        gold.publish(ctx)
    assert sorted(map(tuple, spark.table(f"gold.{table}").collect())) == before
