"""Tier B (local only): every kind of check is told apart in ONE view, governance.v_check_results, by its check_family.

The families (the runbook's chapter on check families explains each):
  contract_lint, contract_registry, source_structure, schema_conformance, row_quality, wap_audit, semantic_interface, semantic_behaviour,
  semantic_service, code_tests, post_run_verification   (and 'unclassified' = a check type nobody has classified yet, shown on purpose, never hidden)
"""
import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from datetime import datetime                                         # noqa: E402

from helpers import bare_ctx, require_local_spark, reset_schemas      # noqa: E402
from lakehouse import governance as G                                 # noqa: E402
from lib import test_log as TL                                        # noqa: E402
from lib.contract_checks import CONTRACT_RESULTS_DDL                  # noqa: E402
from lib.dq_engine import RESULTS_DDL                                 # noqa: E402

NOW = datetime(2026, 11, 27, 9, 0, 0)


def families(spark):
    return {r.check_id: r.check_family for r in spark.table("governance.v_check_results").collect()}


def test_each_kind_of_check_lands_in_its_own_family(spark, pipeline_root, contract_set):
    require_local_spark(spark)
    reset_schemas(spark)
    G.ensure_objects(bare_ctx(spark, pipeline_root, contract_set))
    spark.createDataFrame([
        ("r", NOW, "bronze", "team", "BRZ-001", "columns_present", "fail", 0, 10, "d"),
        ("r", NOW, "silver", "team", "TEAM-002", "unique_strict", "quarantine", 2, 10, "d"),
        ("r", NOW, "gold", "dim_team", "GLD-RECON", "reconcile", "fail", 0, 8, "d"),
    ], RESULTS_DDL).write.mode("append").saveAsTable("governance.dq_rule_results")
    c = lambda layer, typ, name, ok: ("r", NOW, "x.y.z", "1.0.0", layer, typ, name, "error", ok, "d")      # noqa: E731
    spark.createDataFrame([
        c("source", "lint", "L", True), c("contract", "publish", "PUB", True), c("silver", "schema", "S-SILVER", True), c("gold", "schema", "S-GOLD", False),
        c("semantic", "interface", "I", True), c("semantic", "test", "T", True), c("semantic", "sla", "SLA", True),
        c("semantic", "something_new", "NEW", True),
    ], CONTRACT_RESULTS_DDL).write.mode("append").saveAsTable("governance.contract_results")
    spark.createDataFrame([TL.make_row("r", "-m spark", 10, 0, 0, 3, 10, 0, "abc123", NOW)], TL.TEST_RUNS_DDL) \
        .write.mode("append").saveAsTable("governance.test_runs")
    spark.createDataFrame([("r", NOW, "PRV-1", False, "equals golden.json", "differs", "d")], TL.RUN_VERIFICATION_DDL) \
        .write.mode("append").saveAsTable("governance.run_verification")

    got = families(spark)
    assert got == {
        "BRZ-001": "source_structure", "TEAM-002": "row_quality", "GLD-RECON": "wap_audit",
        "L": "contract_lint", "PUB": "contract_registry", "S-SILVER": "schema_conformance", "S-GOLD": "wap_audit",   # a gold schema failure blocks publish: it is a WAP audit
        "I": "semantic_interface", "T": "semantic_behaviour", "SLA": "semantic_service",
        "NEW": "unclassified",                                                           # surfaced, never silently hidden
        "pytest": "code_tests", "PRV-1": "post_run_verification",
    }
    summary = {r.check_family: r.checks_with_findings for r in spark.table("governance.v_check_summary").collect()}
    assert summary["row_quality"] == 1 and summary["wap_audit"] == 1 and summary["code_tests"] == 0 and summary["post_run_verification"] == 1   # TEAM-002 found 2 bad rows; S-GOLD failed


def test_the_test_gate_can_run_before_the_pipeline_ever_has(spark, pipeline_root, contract_set):
    """In the release Job the tests task runs FIRST, so record() must work on an empty catalog, and governance setup must accept its table."""
    require_local_spark(spark)
    reset_schemas(spark)
    TL.record(spark, "spark_catalog", TL.make_row("job-1", "-m spark", 10, 0, 0, 3, 10, 0, "v1", NOW))
    TL.record(spark, "spark_catalog", TL.make_row("job-2", "-m spark", 4, 1, 0, 3, 10, 1, "v2", NOW))
    G.ensure_objects(bare_ctx(spark, pipeline_root, contract_set))
    rows = {r.run_id: (r.passed, r.failed) for r in spark.table("governance.v_check_results").where("check_family = 'code_tests'").collect()}
    assert rows == {"job-1": (True, 0), "job-2": (False, 1)}
    assert TL.outcome(0, 4, 10) == "failed", "a green pytest with too few real passes must not count as a pass"
