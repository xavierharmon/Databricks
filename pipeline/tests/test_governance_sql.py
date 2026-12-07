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


class FakeSpark:
    """Just enough of a session for the gate and the apply loop."""
    def __init__(self, rows=None, boom=()):
        self.rows, self.boom, self.ran = rows, boom, []

    def table(self, name):
        if self.rows is None:
            raise RuntimeError("table not found")
        rows = self.rows

        class T:
            def where(self, _):
                return self

            def collect(self):
                return rows
        return T()

    def sql(self, text):
        if any(b in text for b in self.boom):
            raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
        self.ran.append(text)


class Row:
    def __init__(self, check_id, passed):
        self.check_id, self.passed = check_id, passed


def test_the_certification_gate_is_closed_unless_verification_ran_and_fully_passed():
    assert not G.certification_gate(FakeSpark([Row("a", True)]), "c", None)[0], "no run id"
    assert not G.certification_gate(FakeSpark([]), "c", "r1")[0], "verify never ran for this run"
    assert not G.certification_gate(FakeSpark(None), "c", "r1")[0], "cannot read the verification table"
    ok, why = G.certification_gate(FakeSpark([Row("a", True), Row("b", False)]), "c", "r1")
    assert not ok and "b" in why, "one failing check keeps it closed"
    assert G.certification_gate(FakeSpark([Row("a", True), Row("b", True)]), "c", "r1")[0]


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
