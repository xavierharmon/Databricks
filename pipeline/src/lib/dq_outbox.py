"""The reject outbox: rows our engine rejected, written back out WITH the reason so the source can fix them.

Why: a rejected row is useless if nobody who can fix it ever sees it. Silver keeps the row exactly as it was delivered (`_raw`, a JSON copy of the
bronze row) in governance.dq_quarantine. This module turns the OPEN rejects of one run into one CSV per entity: the original fields, plus
reject_rule_ids and reject_reasons (the rule descriptions, in words). It is engine-independent: it reads the quarantine table, so it works with
the current engine and with any future engine that writes the same table.

It does NOT deliver anything: it produces the file and logs it in governance.dq_outbox_log. Getting the file to the source (a shared folder, a mail,
a ticket) is yours; the log row is the hand-off point, and `status` is for you to move on (ready -> sent -> fixed).

Personal data: the file contains the rejected rows as delivered, plus the reasons. Treat the outbox folder like the landing folder.
"""
import csv
import json
import os
from datetime import datetime

from pyspark.sql import functions as F

OUTBOX_LOG_DDL = "run_id STRING, entity STRING, file_path STRING, rows BIGINT, created_at TIMESTAMP, status STRING, note STRING"
LEAD = ["reject_run_id", "reject_row_id", "reject_rule_ids", "reject_reasons"]


def reasons_text(rule_ids: str, descriptions: dict) -> str:
    """'PLR-003;PLR-007' -> 'PLR-003: Bats must be L, R or B | PLR-007: ...'. An unknown id is shown as the id alone."""
    ids = [x.strip() for x in (rule_ids or "").split(";") if x.strip()]
    return " | ".join(f"{i}: {descriptions[i]}" if descriptions.get(i) else i for i in ids)


def latest_run_with_rejects(spark):
    row = (spark.table("governance.dq_quarantine").where("disposition = 'rejected' AND status = 'open'")
           .orderBy(F.col("checked_at").desc()).select("run_id").first())
    return row["run_id"] if row else None


def build_records(rows, descriptions: dict, run_id: str):
    """Quarantine rows -> (header, list of dict records). The header is reject_* first, then the original fields in delivery order."""
    records, fields = [], []
    for r in rows:
        try:
            payload = json.loads(r["payload"]) if r["payload"] else {}
        except (TypeError, ValueError):
            payload = {"_unreadable_payload": str(r["payload"])[:200]}
        for k in payload:
            if k not in fields:
                fields.append(k)
        rec = {"reject_run_id": run_id, "reject_row_id": r["row_id"], "reject_rule_ids": r["rule_ids"],
               "reject_reasons": reasons_text(r["rule_ids"], descriptions)}
        rec.update(payload)
        records.append(rec)
    return LEAD + fields, records


def write_outbox(spark, pipeline_root: str, run_id: str = None, entities=None, force: bool = False, max_rows: int = 100000, log=print):
    """Write one CSV per entity with open rejects. -> list of result dicts (entity, rows, file, action)."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS governance.dq_outbox_log ({OUTBOX_LOG_DDL})")
    run_id = run_id or latest_run_with_rejects(spark)
    if not run_id:
        log("outbox: no open rejected rows in governance.dq_quarantine: nothing to send back")
        return []
    q = spark.table("governance.dq_quarantine").where((F.col("run_id") == run_id) & (F.col("disposition") == "rejected") & (F.col("status") == "open"))
    names = sorted(r["source_table"] for r in q.select("source_table").distinct().collect())
    if entities:
        names = [n for n in names if n in entities]
    done = {(r["run_id"], r["entity"]) for r in spark.table("governance.dq_outbox_log").where(F.col("run_id") == run_id).collect()}
    desc_rows = spark.table("governance.dq_rules").select("rule_id", "description").collect()
    descriptions = {r["rule_id"]: r["description"] for r in desc_rows}
    results = []
    for entity in names:
        if (run_id, entity) in done and not force:
            log(f"outbox: {entity}: already written for run {run_id} (use --force to write again)")
            results.append({"entity": entity, "rows": 0, "file": "", "action": "skipped"})
            continue
        rows = q.where(F.col("source_table") == entity).orderBy("row_id").limit(max_rows + 1).collect()
        if len(rows) > max_rows:
            raise ValueError(f"{entity}: more than {max_rows} rejected rows. This tool writes one CSV in memory; raise --max-rows or write the "
                             f"file with Spark (a larger design, not built yet)")
        header, records = build_records(rows, descriptions, run_id)
        folder = os.path.join(pipeline_root, "outbox", entity)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, f"{run_id}_rejects.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=header, extrasaction="ignore", restval="")
            w.writeheader()
            w.writerows(records)
        spark.createDataFrame([(run_id, entity, path, len(records), datetime.now(), "ready", "")], OUTBOX_LOG_DDL).write.mode("append").saveAsTable("governance.dq_outbox_log")
        log(f"outbox: {entity}: {len(records)} rows -> {path}")
        results.append({"entity": entity, "rows": len(records), "file": path, "action": "written"})
    return results
