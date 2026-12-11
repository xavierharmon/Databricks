# Databricks notebook source
# MAGIC %md
# MAGIC # D4. Apply DQX rules to the dirty bronze data and compare with our quarantine
# MAGIC Read-only: DQX returns DataFrames; this notebook writes nothing.
# MAGIC
# MAGIC **Predict first** (rules generated from the SOURCE contracts, which are all-STRING like bronze; schema validation off because bronze has extra `_row_id`, `_source_file`, `_ingested_at` columns):
# MAGIC 1. Will DQX flag more or fewer team rows than our quarantine holds? Which of our rules can it never reproduce (hint: the generated set is only not-null checks and a row count)?
# MAGIC 2. Player has an optional `nickname`. Source contract says `required: true`. What will DQX do with it?
# MAGIC
# MAGIC **Sandbox result (seed-7 data, local Spark, DQX 0.17.2):**
# MAGIC | Entity | bronze rows | DQX flagged | our quarantine rows | overlap | DQX only | ours only |
# MAGIC |---|---|---|---|---|---|---|
# MAGIC | team | 15 | 6 | 8 | 5 | 1 | 3 |
# MAGIC | player | 42 | 39 | 13 | 13 | 26 | 0 |
# MAGIC | batting | 84 | 0 | 31 | 0 | 0 | 31 |
# MAGIC
# MAGIC The 39 player flags are almost all `nickname_is_null`: our source contracts use `required: true` to mean "the column is present in the file", DQX reads it as "not null". The quarantine count includes auto-corrected and warning rows, not only rejects. Your workspace data uses other generator settings for tix but FBL is the same CSV, so FBL numbers should match.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import yaml
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.generator import DQGenerator

CATALOG = "pipeline_mlb_dev"
PIPELINE_ROOT = "/Volumes/pipeline_mlb_dev/governance/pipeline"
ws = WorkspaceClient()
engine, gen = DQEngine(ws), DQGenerator(workspace_client=ws, spark=spark)

q = spark.table(f"{CATALOG}.governance.dq_quarantine")
latest_run = q.orderBy(F.col("checked_at").desc()).first().run_id          # the most recent run that quarantined anything
print("comparing with quarantine run", latest_run)
q = q.filter(F.col("run_id") == latest_run)

summary = []
flagged_by_entity = {}
for ent in ("team", "player", "batting"):
    rules = gen.generate_rules_from_contract(contract_file=f"{PIPELINE_ROOT}/contracts/source/fbl_source_{ent}.yaml",
                                             process_text_rules=False, generate_schema_validation=False)
    out = engine.apply_checks_by_metadata(spark.table(f"{CATALOG}.bronze.fbl_{ent}"), rules)      # no .cache(): serverless does not support it (from memory, unverified)
    flagged = {r["_row_id"] for r in out.filter(F.col("_errors").isNotNull() | F.col("_warnings").isNotNull()).select("_row_id").collect()}
    ours = {r.row_id for r in q.filter(F.col("source_table") == ent).select("row_id").collect()}
    per_rule = (out.select(F.explode_outer("_errors").alias("e")).select("e.name").groupBy("name").count().collect())
    summary.append((ent, out.count(), len(rules), len(flagged), len(ours), len(flagged & ours), len(flagged - ours), len(ours - flagged)))
    flagged_by_entity[ent] = sorted((r["name"], r["count"]) for r in per_rule if r["name"])

print(f"{'entity':8s}{'rows':>6s}{'rules':>7s}{'dqx':>6s}{'ours':>6s}{'both':>6s}{'dqx_only':>10s}{'ours_only':>11s}")
for s in summary:
    print(f"{s[0]:8s}{s[1]:6d}{s[2]:7d}{s[3]:6d}{s[4]:6d}{s[5]:6d}{s[6]:10d}{s[7]:11d}")
for ent, rows in flagged_by_entity.items():
    print(ent, "failures by DQX rule:", rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The `required` mismatch, listed
# MAGIC Source columns marked `required: true` whose silver twin says `required: false`. DQX turns each into a not-null rule that fails on legitimate blanks.

# COMMAND ----------

import glob, os

def required_map(path):
    d = yaml.safe_load(open(path, encoding="utf-8"))
    return {p["name"]: p.get("required") for p in d["schema"][0]["properties"]}

mismatch = []
for src in sorted(glob.glob(f"{PIPELINE_ROOT}/contracts/source/*.yaml") + glob.glob(f"{PIPELINE_ROOT}/contracts/tix/source/*.yaml")):
    twin = glob.glob(f"{PIPELINE_ROOT}/contracts/**/{os.path.basename(src).replace('_source_', '_silver_')}", recursive=True)
    if not twin:
        continue
    a, b = required_map(src), required_map(twin[0])
    mismatch += [(os.path.basename(src), col) for col, req in a.items() if req is True and b.get(col) is False]
print(len(mismatch), "columns (sandbox expectation: 11)")
for m in mismatch:
    print(" ", m)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Questions to answer in your notes
# MAGIC 1. Which of our rules does DQX never see here? (Everything that is not `required` or the row count.)
# MAGIC 2. Is `required: true` in a SOURCE contract a bug in our contracts, or a different, legitimate meaning? What would a DQX-friendly convention be (for example `required` only where null is a failure, and a custom property for "column must be present")?
# MAGIC 3. Why does batting show 0 DQX flags although our engine quarantines 31 rows? (Those rules are range, allowed-value and uniqueness rules written for our engine.)
