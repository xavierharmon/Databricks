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

from helpers import (fbl_landing, flat_definitions, load_golden, metric_view_executor, require_local_spark, reset_schemas,   # noqa: E402
                     update_golden_or_skip)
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


TIX_VIEWS = ("mv_sales", "mv_installments", "mv_engagement")


def _view_checks(spark, root, view, definition_sql=None):
    """Run the REAL semantic checks of a tix contract through the plain-SQL stand-in (open-source Spark has no WITH METRICS)."""
    from lib.contract_checks import semantic_checks
    contracts = load_contracts(str(root / "contracts"))
    c = next(x for x in contracts.contracts if x["id"] == f"tix.semantic.{view}")
    sql = definition_sql or (root / "sql" / "tix" / "metric_views" / f"{view}.sql").read_text()
    return c, metric_view_executor(spark, sql), semantic_checks(spark, "sem-run", c, metric_view_executor(spark, sql))


@pytest.mark.parametrize("view", TIX_VIEWS)
def test_the_tix_semantic_contracts_pass_on_the_golden_data(lab, view):
    """Interface, reconcile-to-gold, bounds and freshness all hold. The stand-in proves the formulas and the contract agree with gold; it does
    NOT prove Databricks accepts WITH METRICS or how it types MEASURE(): that needs a real run (tools/probe_workspace.py, then the Job)."""
    spark, _, root, _ = lab
    _, _, rows = _view_checks(spark, root, view)
    assert rows, "no checks ran: this would pass for the wrong reason"
    assert not [(r[5], r[6], r[9]) for r in rows if not r[8]], f"{view} has failing checks"


def test_the_views_reproduce_the_recorded_business_numbers(lab):
    """mv_sales and mv_installments give the numbers you recorded from the workspace, not just numbers that agree with gold."""
    spark, _, root, _ = lab
    _, ex, _ = _view_checks(spark, root, "mv_sales")
    r = ex({"dims": [], "measures": ["fee_revenue", "owned_inventory_profit", "total_earnings", "transfers"]}).first()
    assert (str(r.fee_revenue), str(r.owned_inventory_profit), str(r.total_earnings), r.transfers) == ("26846.06", "3112.75", "29958.81", 2319)
    _, ex, _ = _view_checks(spark, root, "mv_installments")
    r = ex({"dims": [], "measures": ["closed_ever", "closed_now", "plan_orders"]}).first()
    assert (r.closed_ever, r.closed_now, r.plan_orders) == (620, 619, 300)


def test_a_wrong_view_formula_is_caught_by_its_contract(lab):
    """Break it on purpose: define total_earnings as fees only (the classic mistake). The contract must notice; otherwise the tests above prove nothing."""
    spark, _, root, _ = lab
    good = (root / "sql" / "tix" / "metric_views" / "mv_sales.sql").read_text()
    bad = good.replace("expr: SUM(source.fee_total + source.owned_inventory_profit)", "expr: SUM(source.fee_total)")
    assert bad != good
    _, _, rows = _view_checks(spark, root, "mv_sales", bad)
    failing = [r[6] for r in rows if not r[8]]
    assert any("SEM-TIXS" in n for n in failing), f"the wrong formula went unnoticed: {failing}"


def test_a_view_that_fans_out_through_its_join_is_caught(lab):
    """Break it on purpose: join the events on a column that repeats, so each ledger row is counted many times. The totals test must notice."""
    spark, _, root, _ = lab
    good = (root / "sql" / "tix" / "metric_views" / "mv_sales.sql").read_text()
    bad = good.replace("source.event_id = event.event_id", "source.event_category = event.event_category")
    assert bad != good
    _, _, rows = _view_checks(spark, root, "mv_sales", bad)
    assert any(not r[8] and "SEM-TIXS-002" in r[6] for r in rows), "a fanned-out join was not caught by the company-wide totals test"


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
