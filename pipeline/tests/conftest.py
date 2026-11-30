"""Shared pytest setup.

Tier A (no marker): plain Python, no Spark. Runs in seconds.
Tier B (@pytest.mark.spark): needs pyspark. Locally we build a session;
  inside Databricks we reuse the one that already exists.
"""
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest

PIPELINE_ROOT = Path(__file__).resolve().parents[1]   # the pipeline/ folder
# `lakehouse` lives in pipeline/, and `lib` lives in pipeline/src (the zip flattens it; a checkout does not).
# A repo checkout has the source next to the tests. The synced Volume has the SAME code inside lakehouse.zip, which run_tool.py puts on sys.path.
# In the Volume the tests must exercise that zip (the artifact the pipeline really runs). A synced src/ or tools/ folder can be stale and would
# SHADOW the zip (`lib` from an old src/lib, `lakehouse` from the new zip: "cannot import name 'test_log' from 'lib'"), so only a checkout adds them.
IS_CHECKOUT = (PIPELINE_ROOT / "lakehouse").is_dir()
if IS_CHECKOUT:
    for p in (PIPELINE_ROOT / "src", PIPELINE_ROOT):
        sys.path.insert(0, str(p))
    if (PIPELINE_ROOT / "tools").is_dir():     # lets tests import tools such as verify_run
        sys.path.append(str(PIPELINE_ROOT / "tools"))


# The Streamlit app is not part of the synced runtime (no app/ in the Volume), so its tests exist only in the repo.
# Without this, ONE import error in a collected file aborts the whole run, even when -k selects a single test.
collect_ignore = [] if (PIPELINE_ROOT / "app").is_dir() else ["test_app_data.py", "test_app_visual.py"]


@pytest.fixture(scope="session")
def pipeline_root() -> Path:
    return PIPELINE_ROOT


@pytest.fixture(scope="session")
def contract_set(pipeline_root):
    """The real contracts, loaded the same way the runner loads them."""
    from lakehouse.contract_store import load_contracts
    return load_contracts(str(pipeline_root / "contracts"))


@pytest.fixture(scope="session")
def spark():
    """One session for the whole test run. Only created if a test asks for it."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    if "DATABRICKS_RUNTIME_VERSION" in os.environ or os.path.exists("/databricks"):
        yield SparkSession.builder.getOrCreate()      # reuse the cluster's session; never call .master() here
        return

    warehouse = tempfile.mkdtemp(prefix="lakehouse-warehouse-")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", warehouse)       # fresh per session: stale table folders break plain Spark (LOCATION_ALREADY_EXISTS)
        # Governance DDL is `CREATE TABLE x (cols)` with no format: without this, plain Spark demands Hive support.
        .config("spark.sql.legacy.createHiveTableByDefault", "false")
    )
    # Plain open-source Spark is the default: it needs no downloads and matches the runner's --local-mode.
    # Set LAKEHOUSE_TEST_DELTA=1 to test against Delta (needs internet the first time, to fetch the Delta jar).
    if os.environ.get("LAKEHOUSE_TEST_DELTA") == "1":
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = builder.getOrCreate()
    yield session
    session.stop()
    shutil.rmtree(warehouse, ignore_errors=True)
