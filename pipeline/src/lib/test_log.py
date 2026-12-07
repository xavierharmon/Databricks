"""Record every run of the code tests in governance.test_runs, so the gate is auditable like everything else in this pipeline.

Why: data-contract checks write to governance.dq_rule_results / contract_results, but a pytest run used to leave no trace except the
Job task's output. That made "was this code tested before it ran?" unanswerable from the data. One row per test run, stamped with
the code version (VERSION.json fingerprint) the tests ran against, fixes that and prepares the ground for refusing untested code later.
Pure Python except record(), which needs a Spark session.
"""
import json
import os
from datetime import datetime

TEST_RUNS_DDL = ("test_run_id STRING, finished_at TIMESTAMP, suite STRING, passed INT, failed INT, errors INT, skipped INT, "
                 "min_passed INT, outcome STRING, code_version STRING")


VERSION_KEY = "content_fingerprint"        # the key tools/sync_to_volume.py writes into VERSION.json. tests/test_version_stamp.py runs the
                                           # real sync and reads it back through code_version(), so a rename on either side fails a test.


def code_version(pipeline_root):
    """The sync's content fingerprint, or '' when the code did not come from a sync (a local checkout)."""
    try:
        with open(os.path.join(pipeline_root, "VERSION.json")) as fh:
            return str(json.load(fh).get(VERSION_KEY, ""))
    except (OSError, ValueError, AttributeError):
        return ""


def outcome(rc, passed, min_passed):
    """A run counts as passed only if pytest said so AND enough tests really passed (skips are not passes)."""
    return "passed" if rc == 0 and passed >= min_passed else "failed"


def make_row(test_run_id, suite, passed, failed, errors, skipped, min_passed, rc, version, now=None):
    return (str(test_run_id), now or datetime.now(), suite, int(passed), int(failed), int(errors), int(skipped), int(min_passed),
            outcome(rc, passed, min_passed), version)


def record(spark, catalog, row):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.governance")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.governance.test_runs ({TEST_RUNS_DDL})")
    spark.createDataFrame([row], TEST_RUNS_DDL).write.mode("append").saveAsTable(f"{catalog}.governance.test_runs")


# ---- post-run verification results (written by tools/verify_run.py) --------------------------------------------------------------
RUN_VERIFICATION_DDL = "run_id STRING, verified_at TIMESTAMP, check_id STRING, passed BOOLEAN, expected STRING, actual STRING, detail STRING"


def record_verification(spark, catalog, rows):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.governance")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.governance.run_verification ({RUN_VERIFICATION_DDL})")
    if rows:
        spark.createDataFrame(rows, RUN_VERIFICATION_DDL).write.mode("append").saveAsTable(f"{catalog}.governance.run_verification")
