"""Run the pytest suite inside Databricks (or anywhere): the Tier B route.

    run_tool.py --code-dir <.../code> test --pipeline-root /Volumes/<cat>/governance/pipeline -m spark

Why a tool and not a notebook: it follows the pattern you already use (a Python script task through run_tool.py), reads the
SAME synced copy of the code and contracts your pipeline runs from, and fails the Job task when a test fails.

Everything except --pipeline-root and --min-passed is passed straight to pytest, so `-m spark`, `-k name`, `-x` and `-v` all work.

--catalog C and --run-id R (both optional) record the result in C.governance.test_runs, stamped with the code version. Pass the Job's own
run id (`{{job.run_id}}`) so this row and the pipeline's rows share a run_id and can be read together in governance.v_check_results.

--min-passed N makes the task FAIL unless at least N tests actually passed. Use it when this task is a gate: pytest exits 0 when every
test is skipped (a wrong environment can skip the whole suite), and a gate that proved nothing must not look green.
"""
import os
import sys
from datetime import datetime


class _Count:
    passed = failed = errors = skipped = 0

    def pytest_collectreport(self, report):
        if report.skipped:                       # a module-level skip (missing pyspark/streamlit, no tools/) happens at collection, not at setup or call
            self.skipped += 1

    def pytest_runtest_logreport(self, report):
        if report.skipped and report.when in ("setup", "call"):
            self.skipped += 1
        elif report.failed and report.when == "call":
            self.failed += 1
        elif report.failed:                      # a setup or teardown failure
            self.errors += 1
        elif report.when == "call" and report.passed:
            self.passed += 1


def _take(argv, name):
    for i, a in enumerate(argv):
        if a == name and i + 1 < len(argv):
            v = argv[i + 1]
            del argv[i:i + 2]
            return v
        if a.startswith(name + "="):
            del argv[i]
            return a.split("=", 1)[1]
    return None


def main(argv):
    argv = list(argv)
    min_passed = int(_take(argv, "--min-passed") or 0)
    catalog, run_id = _take(argv, "--catalog"), _take(argv, "--run-id")
    root = None
    for i, a in enumerate(argv):
        if a == "--pipeline-root" and i + 1 < len(argv):
            root = argv[i + 1]
            del argv[i:i + 2]
            break
        if a.startswith("--pipeline-root="):
            root = a.split("=", 1)[1]
            del argv[i]
            break
    if not root:
        raise SystemExit("usage: run_tool.py test --pipeline-root <folder holding tests/ and pytest.ini> [pytest arguments]")
    root = root.rstrip("/")
    if not os.path.isdir(os.path.join(root, "tests")):
        raise SystemExit(f"no tests/ folder in {root}. Run tools/sync_to_volume.py first: it copies tests/ next to the pipeline.")
    try:
        import pytest
    except ImportError:
        raise SystemExit("pytest is not installed in this environment. On a serverless Job, add `pytest` and `pyyaml` under "
                         "the task's Environment and libraries (dependencies).")
    # no-cacheprovider: pytest would otherwise try to write .pytest_cache into the Volume
    ini = os.path.join(root, "pytest.ini")           # pytest only accepts a lower-case .ini extension for -c
    ini = ini if os.path.exists(ini) else None
    if ini is None:
        print("warning: no pytest.ini in the pipeline root, so markers are not registered (warnings only). "
              "The sync copies it from the repo: on a case-sensitive system rename pytest.INI to pytest.ini")
    args = [os.path.join(root, "tests")] + (["-c", ini] if ini else []) + ["--rootdir", root, "-p", "no:cacheprovider", "-ra"] + argv
    print("pytest " + " ".join(args))
    count = _Count()
    if catalog:
        from lib import test_log                  # imported BEFORE pytest runs, so `lib` is resolved from the zip and nothing a test adds to sys.path can shadow it
    rc = int(pytest.main(args, plugins=[count]))
    if rc == 0 and count.passed < min_passed:
        print(f"GATE FAILED: only {count.passed} test(s) passed, --min-passed requires {min_passed}. Skips are not passes.")
        rc = 1
    if catalog:                                   # leave a trace in the governance schema, pass or fail
        from pyspark.sql import SparkSession
        row = test_log.make_row(run_id or datetime.now().strftime("%Y%m%d%H%M%S"), " ".join(argv), count.passed, count.failed,
                                count.errors, count.skipped, min_passed, rc, test_log.code_version(root))
        test_log.record(SparkSession.builder.getOrCreate(), catalog, row)
        print(f"recorded in {catalog}.governance.test_runs: {row[8]} ({count.passed} passed, {count.failed} failed, {count.errors} errors, {count.skipped} skipped)")
    return rc
