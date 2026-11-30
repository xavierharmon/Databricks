"""Tier B (local only): ways a gold table could get past the audits, and what actually happens. Every row here was run for real.

Read it as a map of what the write-audit-publish (WAP) audits can and cannot see:

  BLOCKED      the audits see it: the gold step fails, gold-publish is skipped, published gold is untouched.
  UNDETECTED   the audits cannot see it (the data is wrong, but wrong in a way no audit describes). It PUBLISHES. Only the golden
               fingerprints (tests/golden/golden.json, tools/verify_run.py) notice, and only on fixed input.
  OPEN RISK    a known weakness nothing closes yet. These tests are strict expected failures (xfail): they stay visible, and they will
               fail loudly the day someone fixes the weakness, so the marker gets removed on purpose.
These tests drop the pipeline schemas, so they run on a local Spark session only.
"""
import argparse
import shutil

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from helpers import (fbl_base_args, fbl_landing, flat_definitions, load_golden, require_local_spark, reset_schemas)   # noqa: E402
from lakehouse import runner                                                                                           # noqa: E402
from lakehouse.cli import add_common_args                                                                              # noqa: E402
from lakehouse.context import make_context                                                                            # noqa: E402
from lakehouse.contract_store import load_contracts                                                                    # noqa: E402
from lakehouse.errors import StageFailure                                                                              # noqa: E402
from lakehouse.stages import gold                                                                                      # noqa: E402
from lib import golden                                                                                                 # noqa: E402

GOLD = load_golden()["fbl"]
TABLES = list(GOLD["gold_rows"])


class Lab:
    def __init__(self, spark, root, base, tmp):
        self.spark, self.root, self.base, self.tmp, self.n = spark, root, base, tmp, 0

    def snapshot(self):
        return golden.gold_snapshot(self.spark, TABLES)

    def vs_golden(self):
        return golden.diff({k: GOLD[k] for k in ("gold_rows", "gold_sums")}, self.snapshot())

    def run(self, *args):
        self.n += 1
        return runner.main(self.base + list(args) + ["--run-id", f"lab{self.n}"], spark=self.spark), f"lab{self.n}"

    def restore(self, *entities):
        for entity in entities:
            assert self.run("--stages", "gold", "--entities", entity)[0] == 0, f"could not restore the good {entity}"
        assert not self.vs_golden(), "restore did not return gold to the golden state"

    def bad_transforms(self, entity, rewrite):
        d = self.tmp / f"bad_{self.n}_{entity}"
        shutil.copytree(self.root / "transforms", d)
        f = d / "gold" / f"{entity}.sql"
        f.write_text(rewrite(f.read_text().strip().rstrip(";")))
        return d

    def attempt(self, entity, rewrite):
        """Build + audit (+ publish if the audits allow) a deliberately wrong version of one gold table."""
        before = self.snapshot()
        rc, run = self.run("--stages", "gold", "--entities", entity, "--transforms-dir", str(self.bad_transforms(entity, rewrite)))
        steps = {r.step: r.status for r in self.spark.table("governance.pipeline_step_log").where(f"run_id = '{run}'").collect()}
        rules = {r.rule_id for r in self.spark.table("governance.dq_rule_results").where(f"run_id = '{run}' AND layer = 'gold' AND violations > 0").collect()}
        checks = {r.check_name for r in self.spark.table("governance.contract_results").where(f"run_id = '{run}' AND layer = 'gold' AND NOT passed AND severity = 'error'").collect()}
        return dict(rc=rc, steps=steps, rules=rules, checks=checks, changed=self.snapshot() != before)

    def ctx_for(self, run_id):
        args = add_common_args(argparse.ArgumentParser()).parse_args(self.base + ["--run-id", run_id])
        ctx = make_context(args, self.spark)
        ctx.product = "fbl"
        ctx.contracts = load_contracts(ctx.contracts_dir)
        return ctx


@pytest.fixture(scope="module")
def lab(spark, pipeline_root, tmp_path_factory):
    require_local_spark(spark)
    reset_schemas(spark)
    tmp = tmp_path_factory.mktemp("bypass")
    data, defs = fbl_landing(pipeline_root, tmp / "data"), flat_definitions(pipeline_root, tmp / "definitions")
    lab = Lab(spark, pipeline_root, fbl_base_args(pipeline_root, data, defs, ["--fail-on-rejects", "false"]), tmp)
    assert lab.run("--stages", "bronze,silver,gold")[0] == 0
    assert not lab.vs_golden(), "the baseline run does not match golden.json: fix that before reading anything below"
    return lab


# ---- BLOCKED: the audits see these ---------------------------------------------------------------------------------------------
BLOCKED = [
    ("empty_gold",              "dim_team", lambda s: f"SELECT * FROM ({s}) WHERE 1 = 0",                                      {"GLD-RECON"}, {"rowCount > 0"}),
    ("duplicate_keys",          "dim_team", lambda s: f"SELECT * FROM ({s}) a UNION ALL SELECT * FROM ({s}) b",               {"GLD-004", "GLD-RECON"}, set()),
    ("column_dropped",          "dim_team", lambda s: f"SELECT team_id, team_name FROM ({s})",                                 set(), {"declared columns exist"}),
    ("null_in_required_column", "dim_team", lambda s: ("SELECT team_id, CAST(NULL AS STRING) AS team_name, city, league, founded_year, "
                                                       f"home_park, payroll_cap_musd, mascot FROM ({s})"),                     {"GLD-001"}, set()),
]


@pytest.mark.parametrize("name,entity,rewrite,rules,checks", BLOCKED, ids=[b[0] for b in BLOCKED])
def test_blocked_by_the_audits(lab, name, entity, rewrite, rules, checks):
    r = lab.attempt(entity, rewrite)
    assert r["rc"] == 1 and r["steps"][f"gold:{entity}"] == "failed" and r["steps"]["gold-publish"] == "skipped", r
    assert rules <= r["rules"] and checks <= r["checks"], f"expected {rules or checks} to fire, got rules={r['rules']} checks={r['checks']}"
    assert (r["rules"] or r["checks"]), "nothing reported a violation: the audit never ran"
    assert not r["changed"], "published gold changed although the audits failed"
    assert not lab.vs_golden()


# ---- UNDETECTED by audits: wrong values / wrong upstream ------------------------------------------------------------------------
def test_wrong_values_with_the_right_shape_pass_every_audit_and_publish(lab):
    """Keys, row count, nulls and columns are all fine, so no audit objects. Only the golden fingerprint differs."""
    r = lab.attempt("dim_player", lambda s: ("SELECT player_id, first_name, last_name, full_name, birth_date, bats, throws, team_id, position, "
                                             f"height_in + 1 AS height_in, weight_lb, nickname FROM ({s})"))
    try:
        assert r["rc"] == 0 and r["steps"]["gold-publish"] == "ok" and not r["rules"] and not r["checks"], r
        assert r["changed"]
        assert any("fbl_dim_player.height_in" in d for d in lab.vs_golden()), "the golden fingerprint should have noticed"
    finally:
        lab.restore("dim_player")


def test_a_wrong_measure_in_a_fact_table_also_publishes(lab):
    r = lab.attempt("fact_batting", lambda s: ("SELECT player_id, season, team_id, g, ab, h, doubles, triples, hr + 1 AS hr, rbi, bb, so, sb, "
                                               f"singles, total_bases, plate_appearances_approx FROM ({s})"))
    try:
        assert r["rc"] == 0 and r["steps"]["gold-publish"] == "ok" and not r["rules"], r
        assert any("fbl_fact_batting.hr" in d for d in lab.vs_golden())
    finally:
        lab.restore("fact_batting")


def test_corrupt_silver_gives_consistent_but_wrong_gold(lab):
    """Gold is audited AGAINST silver, so if silver itself is wrong, gold agrees with it and every audit passes."""
    spark = lab.spark
    schema, original = spark.table("silver.fbl_team").schema, spark.table("silver.fbl_team").collect()
    spark.createDataFrame([r for r in original if r.team_id not in ("T01", "T02")], schema).write.mode("overwrite").saveAsTable("silver.fbl_team")
    try:
        rc, run = lab.run("--stages", "gold", "--entities", "dim_team")
        assert rc == 0 and spark.table("gold.fbl_dim_team").count() == GOLD["gold_rows"]["fbl_dim_team"] - 2
        assert not spark.table("governance.dq_rule_results").where(f"run_id = '{run}' AND violations > 0").count()
        assert lab.vs_golden(), "the golden fingerprint should have noticed"
    finally:
        spark.createDataFrame(original, schema).write.mode("overwrite").saveAsTable("silver.fbl_team")
        lab.restore("dim_team")


# ---- OPEN RISKS: known weaknesses, kept visible --------------------------------------------------------------------------------
@pytest.mark.xfail(strict=True, reason="OPEN RISK: publish() copies whatever is in gold_stage NOW, not what was audited (time-of-check to time-of-use)")
def test_publish_refuses_a_stage_table_changed_after_its_audit(lab):
    lab.run("--steps", "gold:dim_team")                                                       # build + audit, no publish
    lab.spark.sql("INSERT INTO gold_stage.fbl_dim_team SELECT 'T99','Tampered','Nowhere','North',2000,'Park',1.0,'None'")
    try:
        with pytest.raises(StageFailure):
            gold.publish(lab.ctx_for(f"lab{lab.n}"))
    finally:
        lab.restore("dim_team")


@pytest.mark.xfail(strict=True, reason="OPEN RISK: publish() copies tables one by one, so a crash part-way leaves gold from two different runs")
def test_publish_is_all_or_nothing(lab, monkeypatch):
    from pyspark.sql.readwriter import DataFrameWriter
    d = lab.tmp / "partial"
    shutil.copytree(lab.root / "transforms", d)
    for entity, new in (("dim_team", "SELECT team_id, team_name, city, league, founded_year, home_park, payroll_cap_musd, 'NEWVALUE' AS mascot FROM ({s})"),
                        ("dim_player", "SELECT player_id, first_name, last_name, full_name, birth_date, bats, throws, team_id, position, height_in + 1 AS height_in, weight_lb, nickname FROM ({s})")):
        f = d / "gold" / f"{entity}.sql"
        f.write_text(new.format(s=f.read_text().strip().rstrip(";")))
    lab.run("--steps", "gold:dim_team,gold:dim_player,gold:fact_batting", "--transforms-dir", str(d))   # new content audited and staged
    before, original, calls = lab.snapshot(), DataFrameWriter.saveAsTable, {"n": 0}

    def crash_on_second(self, name, *a, **k):
        if str(name).startswith("gold.fbl_"):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("simulated crash while publishing")
        return original(self, name, *a, **k)

    monkeypatch.setattr(DataFrameWriter, "saveAsTable", crash_on_second)
    try:
        with pytest.raises(RuntimeError):
            gold.publish(lab.ctx_for(f"lab{lab.n}"))
        after = lab.snapshot()
        changed = [t for t in TABLES if after["gold_sums"][t] != before["gold_sums"][t]]
        assert changed in ([], TABLES), f"gold is now a mix of two runs: only {changed} changed"
    finally:
        monkeypatch.undo()
        lab.restore("dim_team", "dim_player", "fact_batting")
