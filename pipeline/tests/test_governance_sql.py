"""Tier A (no Spark): the governance tool that comments and certifies the tables the runner builds (fbl and tix).

Why these tests: the older governance SQL only ever named the Lahman tables, so nothing noticed that gold.fbl_* and gold.tix_* had no comments or
certification. These pin what the tool writes, that certification cannot open without a passing verification, and that text is escaped the way Spark reads it.
"""
import importlib.util
import sys
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
TOOL = PIPELINE / "tools" / "governance_sql.py"
if not TOOL.exists():
    pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)", allow_module_level=True)

from lakehouse.contract_store import load_contracts   # noqa: E402
from lib.contracts import main_object   # noqa: E402


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


G = _load("governance_sql_under_test", TOOL)


@pytest.fixture(scope="module")
def contracts():
    return load_contracts(str(PIPELINE / "contracts"))


def kinds(statements):
    out = {}
    for k, _ in statements:
        out[k] = out.get(k, 0) + 1
    return out


def test_every_gold_table_gets_a_table_comment_and_nothing_certifies_by_default(contracts):
    st, _ = G.build_statements(contracts, "c")
    n_gold = len(contracts.layer("gold", "fbl")) + len(contracts.layer("gold", "tix"))
    assert n_gold == 14 and kinds(st)["table_comment"] == n_gold
    assert "certify" not in kinds(st), "certification must be opt-in"
    assert any("gold.tix_fact_ticket_transfer" in s for _, s in st) and any("gold.fbl_dim_team" in s for _, s in st)


def test_certify_covers_every_gold_table_and_every_semantic_view_of_both_products(contracts):
    st, _ = G.build_statements(contracts, "c", certify=True)
    cert = [s for k, s in st if k == "certify"]
    assert len(cert) == 14 + len(contracts.layer("semantic", "fbl")) + len(contracts.layer("semantic", "tix"))
    assert any("SET TAG ON VIEW c.semantic.mv_sales" in s for s in cert), "the new tix views must be certifiable"
    assert all("system.certification_status" in s for s in cert)


def test_placeholder_descriptions_are_skipped_not_written(contracts):
    assert G.is_placeholder("customer_id", "customer id") and G.is_placeholder("customer_id", "") and not G.is_placeholder("customer_id", "The customer's key.")
    # A small stand-in contract set, so this test does not depend on how many placeholders the repo happens to have (Update 8 wrote them all).
    c = {"id": "t.gold.x", "description": {"purpose": "A table."}, "schema": [{"physicalName": "gold.t_x", "properties": [
         {"name": "customer_id", "description": "customer id"}, {"name": "price", "description": "Price before fees."}]}]}

    class Stub:
        def layer(self, layer, product):
            return [c] if (layer, product) == ("gold", "tix") else []

    st, skipped = G.build_statements(Stub(), "c", ("tix",))
    assert skipped == 1, "the placeholder column must be skipped and counted"
    cols = [s for k, s in st if k == "column_comment"]
    assert len(cols) == 1 and ".price IS" in cols[0] and "customer_id" not in cols[0]


def test_text_is_escaped_the_way_spark_reads_it():
    """In Spark SQL 'It''s' is two adjacent literals and silently becomes 'Its' (checked on Spark 3.5.1). A backslash escape keeps the quote."""
    assert G.sql_str("It's") == "'It\\'s'"
    assert G.sql_str("a\\b") == "'a\\\\b'"
    assert "\n" not in G.sql_str("two\nlines")


def test_tags_apply_writes_tags_only_so_governance_is_the_one_comment_writer(contracts):
    """Two tasks writing one comment meant the last to run won. tags_sql must never emit a COMMENT, for tables or views."""
    ct = _load("catalog_tool_under_test", PIPELINE / "tools" / "catalog_tool.py")
    c = {"id": "x.gold.t", "schema": [{"physicalName": "gold.t", "physicalType": "table"}], "description": {"purpose": "The buyer's fee"}}
    v = {"id": "x.semantic.v", "schema": [{"physicalName": "semantic.v", "physicalType": "view"}], "description": {"purpose": "A view"}}
    cat = {"domains": [{"id": "d", "tag_key": "d"}], "products": [{"id": "p", "name": "P", "domain": "d",
           "artifacts": [{"name": "a", "versions": [{"out": [{"contractId": "x.gold.t"}, {"contractId": "x.semantic.v"}]}]}]}]}
    sql = ct.tags_sql(cat, {"x.gold.t": c, "x.semantic.v": v}, "cat")
    assert "COMMENT" not in sql.upper().replace("COMMENTS", "")
    assert "ALTER TABLE cat.gold.t SET TAGS" in sql and "ALTER VIEW cat.semantic.v SET TAGS" in sql
    assert "SET TAG ON TABLE cat.gold.t `d`;" in sql and "SET TAG ON VIEW cat.semantic.v `d`;" in sql
    assert "buyer" not in sql, "the contract purpose must not travel through the tag tool at all"


def test_set_tags_never_mixes_a_key_only_entry_with_key_value_pairs():
    """The first real Job run rejected ALTER ... SET TAGS ('domain', 'data_product' = 'x') with PARSE_SYNTAX_ERROR at the '='. Every entry in SET TAGS needs a value;
    the key-only domain tag goes through SET TAG ON."""
    ct = _load("catalog_tool_tags_shape", PIPELINE / "tools" / "catalog_tool.py")
    sql = ct.tags_sql(ct.load_catalog(PIPELINE / "catalog"), ct.load_contracts([str(PIPELINE / "contracts")]), "cat")
    set_tags = [l for l in sql.splitlines() if " SET TAGS (" in l]
    key_only = [l for l in sql.splitlines() if l.startswith("SET TAG ON ")]
    assert set_tags and len(key_only) == len(set_tags), "one key-only domain tag per tagged object"
    for line in set_tags:
        entries = line.split("SET TAGS (", 1)[1].rsplit(")", 1)[0].split("', '")
        assert all(" = " in e for e in entries), f"a key-only entry inside SET TAGS: {line}"


def test_the_shipped_catalog_produces_no_comment_statement():
    ct = _load("catalog_tool_shipped", PIPELINE / "tools" / "catalog_tool.py")
    cat = ct.load_catalog(PIPELINE / "catalog")
    cons = ct.load_contracts([str(PIPELINE / "contracts")])
    sql = ct.tags_sql(cat, cons, "cat")
    assert "SET TAGS" in sql and "COMMENT ON" not in sql


def _job_tasks():
    path = PIPELINE / "resources" / "tix_platform.job.yml"
    if not path.exists():
        pytest.skip("resources/ is not in the synced Volume")
    import yaml
    return {t["task_key"]: t for t in yaml.safe_load(path.read_text())["resources"]["jobs"]["tix_platform"]["tasks"]}


def test_job_runs_governance_after_tag_and_only_tag_runs_tags_apply():
    tasks = _job_tasks()
    assert "governance" in tasks, "the Job needs a governance task: it is the only comment writer"
    assert "tag" in [d["task_key"] for d in tasks["governance"]["depends_on"]], "governance must run after tag"
    params = tasks["governance"]["spark_python_task"]["parameters"]
    assert "governance" in params and "--apply" in params and "--certify" not in params
    users = [k for k, t in tasks.items() if "tags-apply" in t["spark_python_task"].get("parameters", [])]
    assert users == ["tag"]


def test_job_has_a_certify_task_that_waits_for_verify_and_governance_and_uses_this_runs_id():
    tasks = _job_tasks()
    assert "certify" in tasks, "without a certify task the metric views lose their certification on every run (CREATE OR REPLACE VIEW)"
    deps = {d["task_key"] for d in tasks["certify"]["depends_on"]}
    assert {"verify", "governance", "tag"} <= deps, "certify must come after verify (its evidence), governance and tag"
    p = tasks["certify"]["spark_python_task"]["parameters"]
    assert "governance" in p and "--certify" in p and "--apply" in p
    assert p[p.index("--run-id") + 1] == "{{job.run_id}}", "certify must use the run id that verify recorded"
    assert p[p.index("--product") + 1] == "fbl,tix"
    for k in ("tag", "governance", "verify"):
        assert "certify" not in {d["task_key"] for d in tasks[k].get("depends_on", [])}
    assert [k for k, t in tasks.items() if "--certify" in t["spark_python_task"].get("parameters", [])] == ["certify"], "only one task certifies"


class FakeSpark:
    """Just enough of a session for the gate and the apply loop. `rows` = governance.run_verification, `log` = governance.gold_publish_log
    (None = the table cannot be read)."""
    def __init__(self, rows=None, boom=(), log=None):
        self.rows, self.boom, self.log, self.ran = rows, boom, log, []

    def table(self, name):
        data = self.log if name.endswith("gold_publish_log") else self.rows
        if data is None:
            raise RuntimeError("table not found")

        class T:
            def where(self, _):
                return self

            def collect(self):
                return data
        return T()

    def sql(self, text):
        if any(b in text for b in self.boom):
            raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
        self.ran.append(text)


class Row:
    def __init__(self, check_id, passed):
        self.check_id, self.passed = check_id, passed


class LogRow:
    def __init__(self, table_name, run_id, minute):
        self.table_name, self.run_id, self.published_at = table_name, run_id, minute   # `minute` is any sortable value


def _gold_names():
    c = load_contracts(str(PIPELINE / "contracts"))
    return [main_object(x)["physicalName"] for p in ("fbl", "tix") for x in c.layer("gold", p)]


def _published_by(run, tables=None, minute=1):
    return [LogRow(t, run, minute) for t in (tables if tables is not None else _gold_names())]


def test_the_certification_gate_is_closed_unless_verification_ran_and_fully_passed():
    assert not G.certification_gate(FakeSpark([Row("a", True)]), "c", None)[0], "no run id"
    assert not G.certification_gate(FakeSpark([]), "c", "r1")[0], "verify never ran for this run"
    assert not G.certification_gate(FakeSpark(None), "c", "r1")[0], "cannot read the verification table"
    ok, why = G.certification_gate(FakeSpark([Row("a", True), Row("b", False)]), "c", "r1")
    assert not ok and "b" in why, "one failing check keeps it closed"
    assert G.certification_gate(FakeSpark([Row("a", True), Row("b", True)]), "c", "r1")[0]


def _run_main(rows, extra, log="by_r1"):
    """Run the real main() with a fake session. Returns (exit code, log lines, statements that ran). `log` defaults to: r1 published every gold table."""
    spark, lines = FakeSpark(rows, log=_published_by("r1") if log == "by_r1" else log), []
    rc = G.main(["--catalog", "c", "--pipeline-root", str(PIPELINE), "--product", "fbl,tix", *extra], log=lines.append, spark=spark)
    return rc, "\n".join(lines), spark.ran


def test_the_gate_also_requires_this_run_to_be_the_latest_publisher_of_every_gold_table():
    names, ok_rows = _gold_names(), [Row("a", True)]
    assert len(names) == 14
    assert G.certification_gate(FakeSpark(ok_rows, log=_published_by("r1")), "c", "r1", names)[0], "the verified run published last"
    ok, why = G.certification_gate(FakeSpark(ok_rows, log=_published_by("r1") + _published_by("r2", names[:1], minute=2)), "c", "r1", names)
    assert not ok and "r2" in why and names[0] in why, "one table re-published later by another run closes the gate and names it"
    assert G.certification_gate(FakeSpark(ok_rows, log=_published_by("r2", minute=0) + _published_by("r1", minute=3)), "c", "r1", names)[0], \
        "an OLD publication by another run does not matter: only the latest one per table counts"
    ok, why = G.certification_gate(FakeSpark(ok_rows, log=_published_by("r1", names[1:])), "c", "r1", names)
    assert not ok and "never logged" in why, "a gold table that was never logged cannot be vouched for"
    assert not G.certification_gate(FakeSpark(ok_rows, log=None), "c", "r1", names)[0], "an unreadable publish log is closed, not open"
    assert not G.certification_gate(FakeSpark(ok_rows, log=[]), "c", "r1", names)[0], "an empty publish log is closed"
    assert G.certification_gate(FakeSpark(ok_rows, log=_published_by("r2")), "c", "r1")[0], "without a table list the publisher check is skipped (old callers)"
    assert G.certification_gate(FakeSpark(ok_rows, log=_published_by(1234)), "c", "1234", names)[0], "run ids are compared as text"


def test_main_passes_the_gold_tables_so_a_later_publisher_closes_the_gate_and_fails_the_task():
    later = _published_by("r1") + _published_by("r2", _gold_names()[:2], minute=2)
    rc, out, ran = _run_main([Row("a", True)], ["--apply", "--certify", "--run-id", "r1"], log=later)
    assert rc == 1 and "CERTIFICATION NOT APPLIED" in out and "latest publisher" in out
    assert not any("certification_status" in s for s in ran)


def test_a_closed_gate_with_apply_fails_loudly_but_still_applies_the_comments():
    rc, out, ran = _run_main([Row("a", False)], ["--apply", "--certify", "--run-id", "r1"])
    assert rc == 1, "a certify task that certified nothing must be red"
    assert "CERTIFICATION NOT APPLIED" in out and "FAILING ON PURPOSE" in out
    assert not any("certification_status" in s for s in ran), "nothing may be certified through a closed gate"
    assert sum(s.startswith("COMMENT ON") for s in ran) > 100, "comments do not depend on the gate and are still written"


def test_a_closed_gate_without_a_run_id_also_fails_with_apply():
    rc, out, _ = _run_main([], ["--apply", "--certify"])
    assert rc == 1 and "CLOSED" in out


def test_a_closed_gate_in_a_dry_run_exits_0_but_says_what_apply_would_do():
    rc, out, ran = _run_main([Row("a", False)], ["--certify", "--run-id", "r1"])
    assert rc == 0 and ran == [] and "this run would certify nothing and FAIL" in out


def test_an_open_gate_certifies_and_exits_0():
    rc, out, ran = _run_main([Row("a", True), Row("b", True)], ["--apply", "--certify", "--run-id", "r1"])
    assert rc == 0 and "CERTIFICATION NOT APPLIED" not in out
    assert sum("certification_status" in s for s in ran) == 19


def test_governance_without_certify_still_exits_0_whatever_the_gate_would_say():
    rc, _, ran = _run_main(None, ["--apply"])
    assert rc == 0 and ran and not any("certification_status" in s for s in ran)


def test_one_failing_statement_is_reported_and_the_rest_still_run():
    spark = FakeSpark(boom=("missing_table",))
    ok, failed = G.apply(spark, [("table_comment", "COMMENT ON TABLE c.gold.ok1 IS 'x'"), ("table_comment", "COMMENT ON TABLE c.gold.missing_table IS 'x'"),
                                 ("table_comment", "COMMENT ON TABLE c.gold.ok2 IS 'x'")], log=lambda *_: None)
    assert ok == 2 and len(failed) == 1 and len(spark.ran) == 2


def test_the_tool_is_registered_and_shipped():
    import re
    assert "toolkit.governance_sql" in (PIPELINE / "run_tool.py").read_text()
    assert "governance_sql.py" in (PIPELINE / "tools" / "build_runner_kit.py").read_text()
    assert re.search(r"def main\(argv", TOOL.read_text())


def test_the_red_gate_test_job_uses_a_wrong_run_id_by_default_and_the_report_still_runs_after_it():
    import re
    import yaml
    path = PIPELINE / "deploy" / "red_gate_test.job.yml"
    if not path.exists():
        pytest.skip("deploy/ is not present in this folder")
    job = yaml.safe_load(path.read_text())["resources"]["jobs"]["tix_platform_red_gate_test"]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    p = tasks["certify_red"]["spark_python_task"]["parameters"]
    assert "--certify" in p and "--apply" in p and p[p.index("--run-id") + 1] == "{{job.parameters.test_run_id}}"
    default = {x["name"]: x["default"] for x in job["parameters"]}["test_run_id"]
    assert default and set(default) == {"0"}, "the default must be an id that cannot have verification rows"
    assert tasks["readiness_after_red"]["run_if"] == "ALL_DONE" and [d["task_key"] for d in tasks["readiness_after_red"]["depends_on"]] == ["certify_red"]
    assert job["email_notifications"]["on_failure"]
    tools = set(re.findall(r'"(\w+)": \("toolkit\.', (PIPELINE / "run_tool.py").read_text()))
    for t in tasks.values():
        q = t["spark_python_task"]["parameters"]
        assert q[q.index("--code-dir") + 2] in tools
    assert set(re.findall(r"pipeline_mlb_\w+", path.read_text())) == {"pipeline_mlb_dev"}
