"""Tier B (local only): the post-run verification task and the --require-tested guard, against a real local FBL run.

The point of the third test is the lesson: after wrong VALUES are published, every GENERIC check still passes (the pipeline's bookkeeping
is fine) and only the FIXTURE check (golden.json) objects. Generic checks protect live data; fixture checks protect the fixed fixture.
"""
import json
import shutil
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
verify_run = pytest.importorskip("verify_run", reason="tools/ is not present (the synced Volume keeps it inside the zip)")
pytestmark = pytest.mark.spark

from helpers import (GOLDEN_PATH, bare_ctx, fbl_base_args, fbl_landing, flat_definitions, require_local_spark, reset_schemas)   # noqa: E402
from lakehouse import governance as G                                                                                            # noqa: E402
from lakehouse import runner                                                                                                     # noqa: E402
from lakehouse.contract_store import load_contracts                                                                              # noqa: E402
from lakehouse.errors import StageFailure                                                                                        # noqa: E402
from lib import test_log as TL                                                                                                   # noqa: E402
from lib.dq_engine import RESULTS_DDL                                                                                            # noqa: E402
from lakehouse.governance import STEP_LOG_DDL                                                                                    # noqa: E402

NOW = datetime(2026, 11, 27, 9, 0, 0)


def make_root(base, pipeline_root, version):
    """A stand-in pipeline root: contracts, golden.json and a VERSION.json, as a synced Volume would have."""
    root = base / f"root_{version}"
    if root.exists():
        return root
    (root / "tests" / "golden").mkdir(parents=True)
    shutil.copytree(pipeline_root / "contracts", root / "contracts")
    shutil.copy(GOLDEN_PATH, root / "tests" / "golden" / "golden.json")
    (root / "VERSION.json").write_text(json.dumps({TL.VERSION_KEY: version}))    # the key the real sync writes (see tests/test_version_stamp.py)
    return root


@pytest.fixture(scope="module")
def run(spark, pipeline_root, tmp_path_factory):
    require_local_spark(spark)
    reset_schemas(spark)
    tmp = tmp_path_factory.mktemp("verify")
    data, defs = fbl_landing(pipeline_root, tmp / "data"), flat_definitions(pipeline_root, tmp / "definitions")
    base = fbl_base_args(pipeline_root, data, defs, ["--fail-on-rejects", "false"])
    assert runner.main(base + ["--stages", "bronze,silver,gold", "--run-id", "vr1"], spark=spark) == 0
    TL.record(spark, "spark_catalog", TL.make_row("job-1", "-m spark", 10, 0, 0, 3, 10, 0, "v1", NOW))      # a passing gate for code version v1
    return spark, base, tmp, load_contracts(str(pipeline_root / "contracts"))


def status(results):
    return {r[0]: r[1] for r in results}


def test_generic_checks_pass_on_a_good_run(run, pipeline_root):
    spark, _, tmp, contracts = run
    res = status(verify_run.generic_checks(spark, "vr1", ["fbl"], str(make_root(tmp, pipeline_root, "v1")), contracts))
    assert res == {"run_recorded": True, "gold_not_empty[fbl]": True, "no_publish_after_failed_audit[fbl]": True, "gold_from_one_run[fbl]": True, "code_was_tested": True}


def test_code_with_no_passing_test_run_is_flagged(run, pipeline_root):
    spark, _, tmp, contracts = run
    res = status(verify_run.generic_checks(spark, "vr1", ["fbl"], str(make_root(tmp, pipeline_root, "v-untested")), contracts))
    assert res["code_was_tested"] is False and res["run_recorded"] is True


def test_wrong_values_pass_every_generic_check_but_not_the_fixture_check(run, pipeline_root):
    spark, base, tmp, contracts = run
    root = str(make_root(tmp, pipeline_root, "v1"))
    assert all(r[1] for r in verify_run.fixture_checks(spark, "vr1", ["fbl"], str(GOLDEN_PATH))), "a good run must match golden.json"
    df = spark.table("gold.fbl_dim_player")
    spark.createDataFrame(df.withColumn("height_in", df.height_in + 1).collect(), df.schema).write.mode("overwrite").saveAsTable("gold.fbl_dim_player")
    try:
        assert all(r[1] for r in verify_run.generic_checks(spark, "vr1", ["fbl"], root, contracts)), "the bookkeeping is fine: generic checks stay green"
        failed = [r[0] for r in verify_run.fixture_checks(spark, "vr1", ["fbl"], str(GOLDEN_PATH)) if not r[1]]
        assert failed == ["fixture_gold_sums[fbl]"], failed
    finally:
        # a FULL gold run, as the Job does: restoring one table alone would leave gold published by two runs (gold_from_one_run would say so)
        assert runner.main(base + ["--stages", "gold", "--run-id", "vr-restore"], spark=spark) == 0


def test_a_publish_after_a_failed_audit_is_flagged(run, pipeline_root):
    """What a bypassed publish guard would look like in the control tables."""
    spark, _, tmp, contracts = run
    spark.createDataFrame([("vr-x", NOW, "gold", "dim_team", "GLD-004", "unique", "fail", 3, 8, "dup keys")], RESULTS_DDL) \
        .write.mode("append").saveAsTable("governance.dq_rule_results")
    spark.createDataFrame([("vr-x", "gold-publish", "ok", NOW, NOW, "")], STEP_LOG_DDL).write.mode("append").saveAsTable("governance.pipeline_step_log")
    res = status(verify_run.generic_checks(spark, "vr-x", ["fbl"], str(make_root(tmp, pipeline_root, "v1")), contracts))
    assert res["no_publish_after_failed_audit[fbl]"] is False


def test_the_task_end_to_end_records_and_sets_the_exit_code(run, pipeline_root):
    spark, _, tmp, _ = run
    good = make_root(tmp, pipeline_root, "v1")
    args = ["--catalog", "spark_catalog", "--pipeline-root", str(good), "--run-id", "vr1", "--product", "fbl", "--fixture", "seed7"]
    assert verify_run.main(args) == 0
    rows = spark.table("governance.v_check_results").where("check_family = 'post_run_verification' AND run_id = 'vr1'").collect()
    assert rows and all(r.passed for r in rows)
    assert verify_run.main(["--catalog", "spark_catalog", "--pipeline-root", str(make_root(tmp, pipeline_root, "v-untested")),
                            "--run-id", "vr1", "--product", "fbl"]) == 1


# ---- --require-tested: the guard itself -------------------------------------------------------------------------------------------
def test_require_tested_accepts_only_a_passing_run_of_this_exact_version(run, pipeline_root):
    spark, _, tmp, contracts = run
    TL.record(spark, "spark_catalog", TL.make_row("job-2", "-m spark", 4, 1, 0, 3, 10, 1, "v-failed", NOW))        # a FAILED run of v-failed
    ctx = lambda v: bare_ctx(spark, make_root(tmp, pipeline_root, v), contracts)                                    # noqa: E731
    G.assert_tested(ctx("v1"))                                                                                      # passing run on record: fine
    for version in ("v-never-tested", "v-failed"):
        with pytest.raises(StageFailure, match="no passing test run"):
            G.assert_tested(ctx(version))
    nov = tmp / "root_no_version"
    nov.mkdir()
    with pytest.raises(StageFailure, match="no VERSION.json"):
        G.assert_tested(bare_ctx(spark, nov, contracts))
