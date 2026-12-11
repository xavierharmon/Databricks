"""Tier B (local Spark): the reject outbox writes the right rows, with reasons, once.

It builds governance.dq_quarantine and governance.dq_rules by hand: open rejects of two entities, plus rows that must NOT be sent (a warning, an already
closed reject, another run). Then it checks what lands in the CSV, that a second call does not write again, and that the safety limits hold.
"""
import csv
import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

PIPELINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PIPELINE / "src"))
from helpers import require_local_spark                       # noqa: E402
from lib import dq_engine as E                                # noqa: E402
from lib import dq_outbox as O                                # noqa: E402


def payload(**kw):
    return json.dumps(kw)


@pytest.fixture()
def gov(spark):
    require_local_spark(spark)
    spark.sql("DROP SCHEMA IF EXISTS governance CASCADE")
    spark.sql("CREATE SCHEMA governance")
    spark.sql(f"CREATE TABLE governance.dq_quarantine ({E.QUARANTINE_DDL})")
    spark.sql(f"CREATE TABLE governance.dq_rules ({E.RULES_DDL})")
    spark.sql(f"CREATE TABLE governance.dq_outbox_log ({O.OUTBOX_LOG_DDL})")
    spark.createDataFrame([("TEAM-004", "silver", "team", "allowed_values", "league", "'North','South'", "quarantine", "League must be North or South", "o", "Y"),
                           ("TEAM-005", "silver", "team", "range", "founded_year", "2000 AND 2030", "quarantine", "Founded year must be plausible", "o", "Y")],
                          E.RULES_DDL).write.mode("append").saveAsTable("governance.dq_rules")
    q = [("r1", None, "team", 3, "TEAM-004", "rejected", payload(team_id="T03", league="East", founded_year="2010"), "open", None),
         ("r1", None, "team", 4, "TEAM-004;TEAM-005", "rejected", payload(team_id="T04", league="West", founded_year="1900"), "open", None),
         ("r1", None, "team", 5, "TEAM-005", "warning", payload(team_id="T05", league="North", founded_year="1990"), "open", None),
         ("r1", None, "team", 6, "TEAM-004", "rejected", payload(team_id="T06", league="Nope", founded_year="2011"), "closed", "fixed at source"),
         ("r1", None, "player", 7, "PLR-001", "rejected", payload(player_id="P7", last_name="Caf\u00e9, Jr."), "open", None),
         ("r0", None, "team", 8, "TEAM-004", "rejected", payload(team_id="T08", league="East", founded_year="2010"), "open", None)]
    spark.createDataFrame(q, "run_id string, checked_at timestamp, source_table string, row_id long, rule_ids string, disposition string, "
                             "payload string, status string, fix_notes string").selectExpr(
        "run_id", "CASE WHEN run_id = 'r1' THEN timestamp'2026-01-02 00:00:00' ELSE timestamp'2026-01-01 00:00:00' END AS checked_at",
        "source_table", "row_id", "rule_ids", "disposition", "payload", "status", "fix_notes").write.mode("append").saveAsTable("governance.dq_quarantine")
    yield spark
    spark.sql("DROP SCHEMA IF EXISTS governance CASCADE")


def read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_only_open_rejected_rows_of_the_run_are_written_with_reasons_and_the_original_fields(gov, tmp_path):
    res = O.write_outbox(gov, str(tmp_path), run_id="r1", log=lambda *_: None)
    assert {x["entity"]: x["rows"] for x in res} == {"team": 2, "player": 1}
    rows = read(tmp_path / "outbox" / "team" / "r1_rejects.csv")
    assert [x["team_id"] for x in rows] == ["T03", "T04"]                         # not T05 (a warning), not T06 (closed), not T08 (another run)
    assert list(rows[0])[:4] == ["reject_run_id", "reject_row_id", "reject_rule_ids", "reject_reasons"]
    assert rows[0]["reject_reasons"] == "TEAM-004: League must be North or South"
    assert rows[1]["reject_reasons"] == "TEAM-004: League must be North or South | TEAM-005: Founded year must be plausible"
    assert (rows[0]["league"], rows[0]["founded_year"]) == ("East", "2010")        # the row exactly as delivered


def test_commas_and_accents_survive_the_csv(gov, tmp_path):
    O.write_outbox(gov, str(tmp_path), run_id="r1", log=lambda *_: None)
    assert read(tmp_path / "outbox" / "player" / "r1_rejects.csv")[0]["last_name"] == "Caf\u00e9, Jr."


def test_an_unknown_rule_id_is_shown_as_the_id_alone():
    assert O.reasons_text("PLR-001;TEAM-004", {"TEAM-004": "League"}) == "PLR-001 | TEAM-004: League"
    assert O.reasons_text("", {}) == "" and O.reasons_text(None, {}) == ""


def test_a_second_call_writes_nothing_until_forced_and_the_log_has_one_line_per_file(gov, tmp_path):
    O.write_outbox(gov, str(tmp_path), run_id="r1", log=lambda *_: None)
    again = O.write_outbox(gov, str(tmp_path), run_id="r1", log=lambda *_: None)
    assert [x["action"] for x in again] == ["skipped", "skipped"]
    assert gov.table("governance.dq_outbox_log").count() == 2
    forced = O.write_outbox(gov, str(tmp_path), run_id="r1", force=True, log=lambda *_: None)
    assert [x["action"] for x in forced] == ["written", "written"]
    row = gov.table("governance.dq_outbox_log").where("entity = 'team'").first()
    assert (row["status"], row["rows"], row["run_id"]) == ("ready", 2, "r1") and row["file_path"].endswith("r1_rejects.csv")


def test_without_a_run_id_the_latest_run_with_open_rejects_is_used(gov, tmp_path):
    res = O.write_outbox(gov, str(tmp_path), log=lambda *_: None)
    assert {x["entity"] for x in res} == {"team", "player"} and all("r1_rejects" in x["file"] for x in res)


def test_the_entities_filter_and_an_empty_run_are_honoured(gov, tmp_path):
    assert [x["entity"] for x in O.write_outbox(gov, str(tmp_path), run_id="r1", entities={"player"}, log=lambda *_: None)] == ["player"]
    msgs = []
    assert O.write_outbox(gov, str(tmp_path), run_id="nope", log=msgs.append) == [] or msgs


def test_more_rows_than_the_limit_is_an_error_not_a_silent_truncation(gov, tmp_path):
    with pytest.raises(ValueError, match="more than 1 rejected rows"):
        O.write_outbox(gov, str(tmp_path), run_id="r1", max_rows=1, log=lambda *_: None)


def test_an_unreadable_payload_is_written_not_dropped(gov, tmp_path):
    gov.createDataFrame([("r2", "team", 1, "TEAM-004", "rejected", "not json {", "open")],
                        "run_id string, source_table string, row_id long, rule_ids string, disposition string, payload string, status string").selectExpr(
        "run_id", "timestamp'2026-02-01 00:00:00' AS checked_at", "source_table", "row_id", "rule_ids", "disposition", "payload", "status",
        "CAST(NULL AS STRING) AS fix_notes").write.mode("append").saveAsTable("governance.dq_quarantine")
    O.write_outbox(gov, str(tmp_path), run_id="r2", log=lambda *_: None)
    assert "_unreadable_payload" in read(tmp_path / "outbox" / "team" / "r2_rejects.csv")[0]


def test_the_outbox_changes_no_quarantine_row(gov, tmp_path):
    before = sorted(map(tuple, gov.table("governance.dq_quarantine").collect()))
    O.write_outbox(gov, str(tmp_path), run_id="r1", log=lambda *_: None)
    assert sorted(map(tuple, gov.table("governance.dq_quarantine").collect())) == before
