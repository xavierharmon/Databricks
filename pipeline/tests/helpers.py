"""Small helpers shared by the Spark tests that run the real pipeline. Plain functions, no pytest magic."""
import os
import shutil
from pathlib import Path

import pytest

PIPELINE_SCHEMAS = ("semantic", "gold", "gold_stage", "silver", "bronze", "governance")


def require_local_spark(spark):
    """Skip unless the session is POSITIVELY a local-master one. Anything we cannot identify as local counts as not throwaway,
    because callers drop schemas next."""
    if "DATABRICKS_RUNTIME_VERSION" in os.environ or os.path.exists("/databricks"):
        pytest.skip("running inside Databricks: this test drops the pipeline schemas, so it never runs here")
    try:
        local = str(spark.sparkContext.master).startswith("local")
    except Exception:  # noqa: BLE001  (Spark Connect / serverless has no sparkContext)
        local = False
    if not local:
        pytest.skip("not a local-master Spark session: this test drops the pipeline schemas, so it refuses to run")


def reset_schemas(spark):
    for s in PIPELINE_SCHEMAS:
        spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")


def flat_definitions(root: Path, dest: Path) -> Path:
    """What tools/sync_to_volume.py does for the runner: every metric view SQL file flattened into one folder."""
    srcs = [root / "sql" / "metric_views", root / "sql" / "fbl" / "metric_views", root / "sql" / "tix" / "metric_views"]    # keep in step with deploy/sync.yml
    if not all(d.is_dir() for d in srcs):
        pytest.skip("no sql/ folder: this looks like the synced Volume, not a repo checkout")
    dest.mkdir(parents=True, exist_ok=True)
    for d in srcs:
        for f in d.glob("*.sql"):
            (dest / f.name).write_text(f.read_text())
    return dest


def fbl_landing(root: Path, dest: Path) -> Path:
    """Lay the repo's FBL CSVs out the way the runner reads them: <data_root>/fbl/<entity folder>/<file>.csv"""
    src = root / "data" / "fbl"
    if not src.is_dir():
        pytest.skip("no data/fbl folder: the FBL source files are not part of the synced Volume")
    for entity in ("teams", "players", "batting"):
        (dest / "fbl" / entity).mkdir(parents=True, exist_ok=True)
        shutil.copy(src / f"{entity}.csv", dest / "fbl" / entity / f"{entity}.csv")
    return dest


def bare_ctx(spark, root: Path, contract_set, run_id="t"):
    """A RunContext good enough for governance setup (no pipeline folders are read)."""
    from lakehouse.context import RunContext
    return RunContext(catalog="test", run_id=run_id, pipeline_root=str(root), data_root=str(root / "data"),
                      contracts_dir=str(root / "contracts"), transforms_dir=str(root / "transforms"),
                      definitions_dir=str(root / "definitions"), landing_dir=str(root / "data" / "fbl"),
                      reports_dir=str(root / "data" / "reports"), local_mode=True, spark=spark, contracts=contract_set,
                      definitions={}, log=lambda *_: None)


# ---- golden numbers -------------------------------------------------------------------------------------------------------------
import json   # noqa: E402
import os     # noqa: E402

GOLDEN_PATH = Path(__file__).resolve().parent / "golden" / "golden.json"


def metric_view_executor(spark, definition_sql: str):
    """A STAND-IN for `SELECT dim, MEASURE(m) FROM <metric view>` on open-source Spark, which has no WITH METRICS.

    It reads the view's YAML and runs it as plain SQL: source and joins in FROM, each field as a grouping expression, each measure as an
    aggregate. That proves the formulas are valid SQL over real data and that the contract's reconcile and bounds tests agree with gold.
    It does NOT prove Databricks accepts the WITH METRICS syntax or how it types MEASURE(): only the workspace probe and a real run show that.
    A measure that references another measure (MEASURE(x) inside a measure) is not supported here."""
    import re
    import yaml
    body = re.search(r"\$\$(.*)\$\$", definition_sql, re.S).group(1).replace("{{catalog}}.", "")
    spec = yaml.safe_load(body)
    fields = {f["name"]: f["expr"] for f in spec.get("fields", [])}
    measures = {m["name"]: m["expr"] for m in spec.get("measures", [])}
    frm = f"{spec['source']} AS source" + "".join(f" LEFT JOIN {j['source']} AS {j['name']} ON {j['on']}" for j in spec.get("joins", []))

    def run(req):
        dims, ms = list(req.get("dims") or []), [m for m in (req.get("measures") or []) if m]
        sel = [f"{fields[d]} AS `{d}`" for d in dims] + [f"{measures[m]} AS `{m}`" for m in ms]
        sql = f"SELECT {', '.join(sel)} FROM {frm}"
        if req.get("where"):
            sql += f" WHERE {req['where']}"
        if dims:
            sql += " GROUP BY " + ", ".join(fields[d] for d in dims)
        if req.get("limit"):
            sql += f" LIMIT {int(req['limit'])}"
        return spark.sql(sql)
    return run


def load_golden():
    return json.loads(GOLDEN_PATH.read_text())


def update_golden_or_skip(product, actual):
    """LAKEHOUSE_UPDATE_GOLDEN=1 rewrites that product's section from the run, then skips so the change is a reviewed diff in Git."""
    if os.environ.get("LAKEHOUSE_UPDATE_GOLDEN") == "1":
        g = load_golden()
        g.setdefault(product, {}).update(actual)
        GOLDEN_PATH.write_text(json.dumps(g, indent=1, sort_keys=True) + "\n")
        pytest.skip(f"golden.json ({product}) rewritten: review `git diff tests/golden/golden.json` before committing")


def fbl_base_args(pipeline_root, data_root, defs, extra=()):
    return ["--catalog", "t", "--pipeline-root", str(pipeline_root), "--data-root", str(data_root), "--product", "fbl",
            "--local-mode", "--definitions-dir", str(defs), *extra]
