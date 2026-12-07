"""Close the gap between "the audit passed" and "this is what got published".

Two problems, two different answers (see docs/RUNBOOK.md section 5c):

1. Time-of-check to time-of-use. build() audits gold_stage.<table>; publish() later copies gold_stage.<table>. If anything changed the staged table
   in between, the audit vouched for content that is not what ships. FIX: build() records a content fingerprint of each staged table as soon as its
   audit is done; publish() recomputes it and refuses, before copying anything, if one differs or was never recorded.
   The fingerprint is (row count, order-independent sum of a 64-bit hash of every row). It works the same on plain Spark and on Delta, so the sandbox
   can prove it. It is not cryptographic: it catches accidental and casual changes, not someone crafting a collision.
2. A crash part-way through publish leaves some gold tables from the new run and some from the old one. Databricks has no multi-table transaction,
   so this is ACCEPTED, not prevented. What changes is that it is DETECTABLE: publish() writes one row per table to governance.gold_publish_log, and
   mixed_runs() (used by tools/verify_run.py) reports when a product's gold tables were last published by different runs. Re-running the Job rebuilds
   and republishes everything, which heals it.
"""
from datetime import datetime

FINGERPRINT_DDL = "run_id STRING, stage_table STRING, recorded_at TIMESTAMP, row_count BIGINT, content_hash STRING"
PUBLISH_LOG_DDL = "run_id STRING, table_name STRING, published_at TIMESTAMP, row_count BIGINT, status STRING"
FINGERPRINT_TABLE, PUBLISH_LOG_TABLE = "governance.gold_audit_fingerprint", "governance.gold_publish_log"


def fingerprint(spark, table):
    """(row_count, content_hash) of a table. The hash is a sum, so row order does not matter; DECIMAL(38,0) so the sum cannot overflow."""
    r = spark.table(table).selectExpr("count(*) AS n", "CAST(coalesce(sum(CAST(xxhash64(*) AS DECIMAL(38,0))), 0) AS STRING) AS h").first()
    return int(r.n), str(r.h)


def record_fingerprint(spark, run_id, stage_table):
    n, h = fingerprint(spark, stage_table)
    spark.createDataFrame([(str(run_id), stage_table, datetime.now(), n, h)], FINGERPRINT_DDL).write.mode("append").saveAsTable(FINGERPRINT_TABLE)


def changed_since_audit(spark, run_id, stage_tables):
    """Problems (empty list = safe to publish): a staged table that has no recorded fingerprint, or whose content differs from it."""
    rec = {}
    for r in spark.table(FINGERPRINT_TABLE).where(f"run_id = '{run_id}'").collect():       # later rows win: a re-built table is re-fingerprinted
        if r.stage_table not in rec or r.recorded_at >= rec[r.stage_table].recorded_at:
            rec[r.stage_table] = r
    problems = []
    for t in stage_tables:
        if t not in rec:
            problems.append(f"{t}: no audit fingerprint was recorded for this run")
            continue
        n, h = fingerprint(spark, t)
        if (n, h) != (rec[t].row_count, rec[t].content_hash):
            problems.append(f"{t}: changed after its audit (audited {rec[t].row_count} rows, now {n})")
    return problems


def log_publish(spark, run_id, table, rows):
    spark.createDataFrame([(str(run_id), table, datetime.now(), int(rows), "published")], PUBLISH_LOG_DDL).write.mode("append").saveAsTable(PUBLISH_LOG_TABLE)


def mixed_runs(spark, tables):
    """(last_run_by_table, never_logged, is_mixed). Mixed = the tables were last published by more than one run, or only some of them were ever logged."""
    quoted = ",".join(f"'{t}'" for t in tables)
    last = {}
    for r in spark.table(PUBLISH_LOG_TABLE).where(f"table_name IN ({quoted})").collect():
        if r.table_name not in last or r.published_at >= last[r.table_name][1]:
            last[r.table_name] = (r.run_id, r.published_at)
    ids = {t: v[0] for t, v in last.items()}
    unlogged = [t for t in tables if t not in ids]
    return ids, unlogged, len(set(ids.values())) > 1 or bool(ids and unlogged)
