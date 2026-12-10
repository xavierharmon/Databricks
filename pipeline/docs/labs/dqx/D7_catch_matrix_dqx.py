# Databricks notebook source
# MAGIC %md
# MAGIC # D7. Track J, DQX side: run DQX on the scratch copies
# MAGIC Run `docs/labs/catch_matrix/J0_setup.sql` and `J2_bad_data.sql`, `J4_renamed_column.sql` first. This notebook READS the scratch tables in `pipeline_mlb_dev.zz_lab` and never writes.
# MAGIC
# MAGIC **Predict each before you run it:**
# MAGIC * J2 (a negative `fee_total` and a duplicated `transaction_id`): does the rule set generated from the gold contract catch it? And a set with two hand-written rules added?
# MAGIC * J4 (`fee_total` renamed `fees_total`): does `has_valid_schema` catch it?

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.generator import DQGenerator

CATALOG = "pipeline_mlb_dev"
ROOT = "/Volumes/pipeline_mlb_dev/governance/pipeline"
ws = WorkspaceClient()
engine, gen = DQEngine(ws), DQGenerator(workspace_client=ws, spark=spark)
generated = gen.generate_rules_from_contract(contract_file=f"{ROOT}/contracts/tix/gold/tix_gold_fact_ticket_transfer.yaml", process_text_rules=False)
print("generated from the gold contract:", len(generated), sorted({r["check"]["function"] for r in generated}))

hand = [
    {"name": "fee_total_not_negative", "criticality": "error",
     "check": {"function": "is_not_less_than", "arguments": {"column": "fee_total", "limit": 0}}},
    {"name": "transaction_id_unique", "criticality": "error",
     "check": {"function": "is_unique", "arguments": {"columns": ["transaction_id"]}}},
]

def flagged(df, rules):
    out = engine.apply_checks_by_metadata(df, rules)
    return out.filter(F.col("_errors").isNotNull() | F.col("_warnings").isNotNull()).count()

# COMMAND ----------

j2 = spark.table(f"{CATALOG}.zz_lab.tix_fact_ticket_transfer")
print("J2 rows", j2.count())
print("J2 flagged by the generated set    :", flagged(j2, generated))
print("J2 flagged by generated + hand rules:", flagged(j2, generated + hand))

# COMMAND ----------

j4 = spark.table(f"{CATALOG}.zz_lab.tix_fact_ticket_transfer_renamed")
try:
    print("J4 flagged by the generated set (strict schema check):", flagged(j4, generated))
except Exception as e:      # noqa: BLE001  (a renamed column can make other rules fail to resolve)
    print("J4 raised:", type(e).__name__, str(e)[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC Fill the DQX column of the matrix in `CATCH_MATRIX_LAB.md` from these three numbers. If J4 raises, that itself is the answer to "does DQX notice": it noticed by failing, but not by a clean report.
