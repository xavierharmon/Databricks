"""Tier A (no Spark): the gold publish carries the contract's column comments through the overwrite. (Update 18)

Why: on 2026-12-08 DESCRIBE HISTORY showed every publish (CREATE OR REPLACE TABLE AS SELECT) wiping the column comments until `governance` ran minutes later.
The fix attaches the comments to the DataFrame that is published and reads the table back. These tests use small fakes that behave like Spark where it matters:
a replace keeps ONLY the comments that are in the incoming DataFrame's column metadata (the rule the experiment in docs/DELTA_AND_LINEAGE_LAB.md step 2 showed).
The real Delta behaviour is proven only by the workspace check in docs/WORKSPACE_TEST_PLAN.md Phase 10.
"""
import re
from pathlib import Path

import pytest

from lib import comments as C

PIPELINE = Path(__file__).resolve().parent.parent


class Field:
    def __init__(self, name, metadata):
        self.name, self.metadata = name, metadata


class FakeDF:
    """columns + per-column metadata; withMetadata returns a NEW frame, like Spark."""
    def __init__(self, spark, cols, meta=None, table=None):
        self.spark, self.columns, self.meta, self.table = spark, list(cols), dict(meta or {}), table

    @property
    def schema(self):
        return {c: Field(c, {"comment": self.meta[c]} if self.meta.get(c) else {}) for c in self.columns}

    def withMetadata(self, column, md):
        if not self.spark.has_with_metadata:
            raise AttributeError("withMetadata")
        return FakeDF(self.spark, self.columns, {**self.meta, column: md["comment"]}, self.table)

    @property
    def write(self):
        return Writer(self)


class Writer:
    def __init__(self, df):
        self.df, self.opts = df, {}

    def mode(self, m):
        self.opts["mode"] = m
        return self

    def option(self, k, v):
        self.opts[k] = v
        return self

    def saveAsTable(self, name):
        assert self.opts == {"mode": "overwrite", "overwriteSchema": "true"}, "the publish write must stay exactly what it always was"
        sp = self.df.spark
        sp.tables[name] = FakeDF(sp, self.df.columns, self.df.meta, name)     # a REPLACE: only the incoming frame's comments survive
        sp.writes.append(name)


class FakeSpark:
    def __init__(self, cols, has_with_metadata=True, refuse_comment_on=()):
        self.has_with_metadata, self.refuse, self.writes, self.ran = has_with_metadata, set(refuse_comment_on), [], []
        self.tables = {"gold_stage.t": FakeDF(self, cols)}                    # the staging table: NO comments
        self.tables["gold.t"] = FakeDF(self, cols, {c: "old comment" for c in cols}, "gold.t")

    def table(self, name):
        return self.tables[name]

    def sql(self, q):
        m = re.match(r"COMMENT ON COLUMN gold\.t\.(\w+) IS '(.*)'$", q)
        assert m, q
        if m.group(1) in self.refuse:
            raise RuntimeError("refused")
        t = self.tables["gold.t"]
        t.meta[m.group(1)] = m.group(2)
        self.ran.append(q)


COLS = [("event_id", "Unique id of the event."), ("sport", "baseball, football or basketball.\nSecond line.")]


def test_the_comments_come_through_the_replace_and_nothing_is_repaired():
    sp = FakeSpark(["event_id", "sport", "city"])
    r = C.publish_with_comments(sp, "gold_stage.t", "gold.t", COLS, log=lambda *_: None)
    assert r == {"expected": 2, "carried": 2, "repaired": 0, "failed": 0} and sp.ran == []
    assert C.comment_of(sp.table("gold.t"), "event_id") == "Unique id of the event."
    assert C.comment_of(sp.table("gold.t"), "sport") == "baseball, football or basketball. Second line.", "a line break becomes a space, exactly as governance writes it"
    assert C.comment_of(sp.table("gold.t"), "city") == "", "a column with no contract comment gets none"
    assert C.describe(r) == "column comments carried through the replace 2/2"


def test_without_the_fix_the_replace_wipes_every_comment_which_is_the_bug_this_update_fixes():
    sp = FakeSpark(["event_id", "sport"])
    sp.table("gold_stage.t").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.t")     # the old publish: no metadata attached
    assert C.comment_of(sp.table("gold.t"), "event_id") == "" and C.comment_of(sp.table("gold.t"), "sport") == ""


def test_if_the_carry_does_not_take_the_read_back_repairs_every_comment_and_says_so(monkeypatch):
    sp2 = FakeSpark(["event_id", "sport"])
    monkeypatch.setattr(C, "carry_comments", lambda df, comments: df)     # simulate "the carry did not take": the replace keeps nothing
    r = C.publish_with_comments(sp2, "gold_stage.t", "gold.t", COLS, log=lambda *_: None)
    assert r["carried"] == 0 and r["repaired"] == 2 and r["failed"] == 0 and len(sp2.ran) == 2
    assert C.comment_of(sp2.table("gold.t"), "event_id") == "Unique id of the event."
    assert "REPAIRED 2" in C.describe(r)


def test_a_comment_that_cannot_be_written_is_reported_and_never_fails_the_publish(monkeypatch):
    sp = FakeSpark(["event_id", "sport"], refuse_comment_on=("sport",))
    monkeypatch.setattr(C, "carry_comments", lambda df, comments: df)
    seen = []
    r = C.publish_with_comments(sp, "gold_stage.t", "gold.t", COLS, log=seen.append)
    assert r["repaired"] == 1 and r["failed"] == 1 and any("sport" in m for m in seen) and "FAILED 1" in C.describe(r)


def test_an_engine_without_withMetadata_fails_loudly_in_carry_so_the_repair_path_is_the_only_route():
    sp = FakeSpark(["event_id"], has_with_metadata=False)
    with pytest.raises(AttributeError):
        C.carry_comments(sp.table("gold_stage.t"), [("event_id", "x")])


def test_the_published_write_is_the_same_write_as_before():
    sp = FakeSpark(["event_id", "sport"])
    C.publish_with_comments(sp, "gold_stage.t", "gold.t", COLS, log=lambda *_: None)
    assert sp.writes == ["gold.t"]       # one overwrite + overwriteSchema saveAsTable (the writer asserts the options)


def test_placeholders_are_skipped_the_same_way_governance_skips_them():
    obj = {"properties": [{"name": "customer_id", "description": "customer id"}, {"name": "x", "description": ""}, {"name": "y"},
                          {"name": "city", "description": "City of the venue."}]}
    keep, skipped = C.contract_column_comments(obj)
    assert keep == [("city", "City of the venue.")] and skipped == 3


def test_a_column_the_table_does_not_have_is_ignored_not_an_error():
    sp = FakeSpark(["event_id"])
    r = C.publish_with_comments(sp, "gold_stage.t", "gold.t", COLS + [("gone", "A column that was dropped.")], log=lambda *_: None)
    assert r["repaired"] == 0 and r["failed"] == 0 and C.comment_of(sp.table("gold.t"), "gone") == ""


def test_governance_and_the_publish_share_one_implementation_of_the_text_rules():
    if not (PIPELINE / "lakehouse").is_dir():
        pytest.skip("not a repo checkout: tools/ is not importable here (the synced Volume keeps it inside the zip)")
    import governance_sql as G
    assert G.sql_str is C.sql_str and G.is_placeholder is C.is_placeholder
    assert C.sql_str("It's") == "'It\\'s'"


def test_gold_publish_uses_the_helper_and_logs_which_route_worked():
    if not (PIPELINE / "lakehouse" / "stages" / "gold.py").exists():
        pytest.skip("not a repo checkout: the runner code is inside the zip")
    src = (PIPELINE / "lakehouse" / "stages" / "gold.py").read_text()
    assert "publish_with_comments(spark, stage_table(physical), physical, columns, log=ctx.log)" in src and "describe(c)" in src
    assert 'df.write.mode("overwrite")' not in src[src.index("def publish"):], "publish must not go back to writing the staged frame directly"


def test_every_real_gold_column_description_in_the_contracts_would_be_carried():
    from lakehouse.contract_store import load_contracts
    from lib.contracts import main_object
    contracts = load_contracts(str(PIPELINE / "contracts"))
    total = 0
    for product in ("fbl", "tix"):
        for c in contracts.layer("gold", product):
            keep, skipped = C.contract_column_comments(main_object(c))
            assert skipped == 0, f"{c['id']}: {skipped} placeholder descriptions (governance would skip them too)"
            total += len(keep)
    assert total == 150, "governance applied 150 column comments to gold in your workspace; the publish must carry the same number"
