"""Tier A (no Spark): the Ontology readiness report finds what is missing, never fails, and never lets one broken check hide the rest.

Why these tests: a report that always says OK is worse than none. Each gap test damages a COPY of the repo in one specific way and expects that exact GAP.
"""
import importlib.util
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
TOOLS = PIPELINE / "tools"
if not (TOOLS / "ontology_readiness.py").exists():
    pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)", allow_module_level=True)

sys.path.insert(0, str(TOOLS))
spec = importlib.util.spec_from_file_location("ontology_readiness_under_test", TOOLS / "ontology_readiness.py")
R = importlib.util.module_from_spec(spec)
sys.modules["ontology_readiness_under_test"] = R
spec.loader.exec_module(R)


@pytest.fixture()
def repo(tmp_path):
    for d in ("contracts", "sql", "catalog", "resources"):
        shutil.copytree(PIPELINE / d, tmp_path / d, ignore=shutil.ignore_patterns("__pycache__"))
    return tmp_path


def run(root, **kw):
    return R.run_checks(str(root), ("fbl", "tix"), **kw)


def status(findings, check_contains):
    hits = [f for f in findings if check_contains in f["check"]]
    assert len(hits) == 1, (check_contains, [f["check"] for f in findings])
    return hits[0]["status"], hits[0]


def edit(path, old, new, count=1):
    b = path.read_bytes().decode("utf-8")
    assert b.count(old) >= 1, (path, old)
    path.write_bytes(b.replace(old, new, count).encode("utf-8"))


def test_the_shipped_repo_has_no_gap_and_the_live_part_is_marked_not_run(repo):
    f = run(repo)
    gaps = [x["check"] for x in f if x["status"] == R.GAP]
    # Update 15: the six tix gold tables the first live run found in no product are now in tix-customer-engagement (4) and tix-ml-features (2).
    assert gaps == [], gaps
    assert status(f, "belongs to a data product")[0] == R.OK
    assert status(f, "live checks")[0] == R.INFO
    assert sum(1 for x in f if x["status"] == R.OK) >= 8


def test_a_missing_gold_column_description_is_a_gap_and_names_the_column(repo):
    p = next((repo / "contracts" / "tix" / "gold").glob("*fact_purchase_journey*.yaml"))
    import yaml
    doc = yaml.safe_load(p.read_text())
    col = doc["schema"][0]["properties"][0]
    col["description"] = col["name"].replace("_", " ")
    p.write_text(yaml.safe_dump(doc, sort_keys=False))
    st, f = status(run(repo), "gold column descriptions")
    assert st == R.GAP and col["name"] in f["detail"]


def test_a_metric_view_field_without_a_comment_is_a_gap(repo):
    p = repo / "sql" / "tix" / "metric_views" / "mv_sales.sql"
    import re
    text = p.read_text()
    text2 = re.sub(r"\n\s+comment: \"[^\"\n]*\"", "", text, count=2)
    assert text2 != text
    p.write_text(text2)
    st, f = status(run(repo), "per-field comment")
    assert st == R.GAP and "mv_sales" in f["detail"]


def test_a_missing_metric_view_file_is_a_gap(repo):
    (repo / "sql" / "fbl" / "metric_views" / "mv_fbl_roster.sql").unlink()
    st, f = status(run(repo), "definition file")
    assert st == R.GAP and "mv_fbl_roster" in f["detail"]


def test_a_contract_and_view_that_disagree_on_fields_is_a_gap(repo):
    p = repo / "sql" / "fbl" / "metric_views" / "mv_fbl_roster.sql"
    text = p.read_text()
    assert text.count("- name: team_name\n") == 1          # a FIELD (the first "- name: team" is a join, which is not compared)
    p.write_text(text.replace("- name: team_name\n", "- name: team_name_renamed\n"))
    st, f = status(run(repo), "same fields")
    assert st == R.GAP and "team_name" in f["detail"]


def test_a_job_without_governance_after_tag_is_a_gap(repo):
    p = repo / "resources" / "tix_platform.job.yml"
    edit(p, "task_key: governance\r\n          depends_on:\r\n            - task_key: tag", "task_key: governance\r\n          depends_on:\r\n            - task_key: pipeline")
    assert status(run(repo), "governance after tag")[0] == R.GAP


def test_no_job_file_is_unknown_not_a_failure(repo):
    (repo / "resources" / "tix_platform.job.yml").unlink()
    assert status(run(repo), "governance after tag")[0] == R.UNKNOWN


def test_a_table_that_is_in_no_product_is_a_gap_and_is_named(repo):
    import yaml
    p = next((repo / "catalog" / "products").glob("*tix*sales*.y*ml"), None) or sorted((repo / "catalog" / "products").glob("*.y*ml"))[-1]
    doc = yaml.safe_load(p.read_text())
    out = doc["artifacts"][0]["versions"][0]["out"]
    gone = out.pop()["contractId"]
    p.write_text(yaml.safe_dump(doc, sort_keys=False))
    st, f = status(run(repo), "belongs to a data product")
    assert st == R.GAP and gone.split(".")[-1] in f["detail"]


def test_a_task_with_certify_is_reported(repo):
    p = repo / "resources" / "tix_platform.job.yml"
    edit(p, "              - --apply\r\n          environment_key: Default\r\n        - task_key: train_model",
         "              - --apply\r\n              - --certify\r\n          environment_key: Default\r\n        - task_key: train_model")
    assert status(run(repo), "certifies tables")[0] == R.OK


def test_one_crashing_check_becomes_unknown_and_the_others_still_run(repo, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("boom")
    monkeypatch.setattr(R, "check_descriptions", boom)
    f = run(repo)
    assert any(x["status"] == R.UNKNOWN and x["check"] == "check crashed" and "boom" in x["detail"] for x in f)
    assert status(f, "definition file")[0] == R.OK


def test_main_returns_zero_with_gaps_with_a_bad_folder_and_with_nonsense_arguments(repo, tmp_path):
    (repo / "sql" / "fbl" / "metric_views" / "mv_fbl_roster.sql").unlink()
    out = []
    assert R.main(["--pipeline-root", str(repo)], log=out.append) == 0
    assert "gap=" in out[-1] and "TO CLOSE" in out[-1]
    out = []
    assert R.main(["--pipeline-root", str(tmp_path / "nothing-here")], log=out.append) == 0
    assert "UNKNOWN" in out[-1]
    assert R.main(["--live", "--product"], log=lambda s: None) == 0


class FakeSpark:
    """Answers the three information_schema reads the live check makes."""
    def __init__(self, tables, columns, tags, boom=()):
        self.tables, self.columns, self.tags, self.boom = tables, columns, tags, boom

    def sql(self, text):
        if any(b in text for b in self.boom):
            raise RuntimeError("no permission")
        rows = self.tables if "information_schema.tables" in text else self.columns if "information_schema.columns" in text else self.tags
        return NS(collect=lambda: rows)


def _live_world(repo, comments=True, tag=True, only=None):
    """only: a set of contract ids that carry the tag (default: all of them)."""
    from lakehouse.contract_store import load_contracts
    exp = R._expected(load_contracts(str(repo / "contracts")), ("fbl", "tix"), "cat")
    tables = [NS(table_schema=s, table_name=t, comment="c" if comments else "") for s, t, _, _, _ in exp]
    cols = [NS(table_schema=s, table_name=t, column_name=c, comment="c" if comments else None) for s, t, _, d, _ in exp for c in d]
    tags = [NS(schema_name=s, table_name=t, tag_name="data_product") for s, t, _, _, cid in exp if only is None or cid in only] if tag else []
    return tables, cols, tags


def test_live_all_present_is_ok(repo):
    f = run(repo, spark=FakeSpark(*_live_world(repo)), catalog="cat", live=True)
    assert [status(f, c)[0] for c in ("expected tables", "table and view comments", "column comments", "data_product tag")] == [R.OK] * 4


def test_live_empty_comments_and_missing_tags_are_gaps(repo):
    f = run(repo, spark=FakeSpark(*_live_world(repo, comments=False, tag=False)), catalog="cat", live=True)
    assert status(f, "table and view comments")[0] == R.GAP
    assert status(f, "column comments")[0] == R.GAP
    assert status(f, "data_product tag")[0] == R.GAP


def test_live_query_that_fails_is_unknown_never_ok(repo):
    f = run(repo, spark=FakeSpark(*_live_world(repo), boom=("information_schema.columns",)), catalog="cat", live=True)
    assert status(f, "column comments")[0] == R.UNKNOWN
    f = run(repo, spark=None, catalog="cat", live=True)
    assert status(f, "live checks")[0] == R.UNKNOWN


def test_live_a_table_outside_every_product_is_not_reported_as_missing_a_tag(repo):
    """Found by the first live run: 6 tables are in no product, so they never get the tag. The tag check must not blame the tag task for them."""
    from lakehouse.contract_store import load_contracts
    exp = R._expected(load_contracts(str(repo / "contracts")), ("fbl", "tix"), "cat")
    outputs = {cid for *_, cid in exp if not cid.endswith(("dim_event", "dim_customer"))}
    contracts = load_contracts(str(repo / "contracts"))
    rows = R.check_live(FakeSpark(*_live_world(repo, only=outputs)), "cat", contracts, ("fbl", "tix"), product_outputs=outputs)
    assert [x for x in rows if x["check"] == "data_product tag present"][0]["status"] == R.OK
    rows = R.check_live(FakeSpark(*_live_world(repo, only=outputs - {next(iter(outputs))})), "cat", contracts, ("fbl", "tix"), product_outputs=outputs)
    assert [x for x in rows if x["check"] == "data_product tag present"][0]["status"] == R.GAP


def test_live_untagged_metric_views_get_the_recreated_every_run_hint(repo):
    from lakehouse.contract_store import load_contracts
    contracts = load_contracts(str(repo / "contracts"))
    t, c, tg = _live_world(repo)
    tg = [r for r in tg if not r.table_name.startswith("mv_")]
    rows = R.check_live(FakeSpark(t, c, tg), "cat", contracts, ("fbl", "tix"))
    row = [x for x in rows if x["check"] == "data_product tag present"][0]
    assert row["status"] == R.GAP and "after every pipeline run" in row["fix"]

def _tix_job():
    import yaml
    return yaml.safe_load((PIPELINE / "resources" / "tix_platform.job.yml").read_text())["resources"]["jobs"]["tix_platform"]


def test_job_runs_the_live_readiness_report_last_even_when_an_earlier_task_failed():
    job = _tix_job()
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert "readiness" in tasks, "the Job needs a readiness task so drift is reported on every run"
    t = tasks["readiness"]
    assert [d["task_key"] for d in t["depends_on"]] == ["certify"], "it reports the state certify leaves, so it runs after certify"
    assert t.get("run_if") == "ALL_DONE", "a report that is skipped when something failed is useless exactly when it is needed"
    p = t["spark_python_task"]["parameters"]
    assert "readiness" in p and "--live" in p and p[p.index("--catalog") + 1] == "pipeline_mlb_dev" and p[p.index("--product") + 1] == "fbl,tix"
    assert "--strict" not in p, "the report must stay report-only: the Job's red/green is decided by the other tasks"
    assert not [k for k, x in tasks.items() if "readiness" in {d["task_key"] for d in x.get("depends_on", [])}], "nothing may wait on the report"


def test_the_job_wired_readiness_arguments_parse_and_the_report_never_fails():
    out = []
    rc = R.main(["--pipeline-root", str(PIPELINE), "--product", "fbl,tix", "--catalog", "pipeline_mlb_dev", "--live"], log=out.append)
    assert rc == 0 and "READINESS" in "\n".join(out)


def test_the_job_emails_on_failure():
    n = _tix_job().get("email_notifications") or {}
    assert n.get("on_failure") and all("@" in a for a in n["on_failure"]), "a failed run (rejects, closed gate, failed verify) must reach someone"

