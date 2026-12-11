# Databricks notebook source
# MAGIC %md
# MAGIC # D1. Hello DQX: two hand-written checks on three rows
# MAGIC Needs D0 to have passed (`%pip` installs again here because a new notebook session starts clean).
# MAGIC
# MAGIC **Predict first** (write it down): for the rows `(1, 5)`, `(2, 50)`, `(NULL, 3)` with an `error` check "id is not null" and a `warn` check "qty between 1 and 10":
# MAGIC 1. Which rows land in the **good** frame and which in the **bad** frame?
# MAGIC 2. Which row has a value in `_errors` and which in `_warnings`?
# MAGIC 3. Does a `warn` row count as good or bad?
# MAGIC
# MAGIC Answers are in the last cell. Sandbox-verified (DQX 0.17.2); not yet run in your workspace.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine

engine = DQEngine(WorkspaceClient())
df = spark.createDataFrame([(1, 5), (2, 50), (None, 3)], "id int, qty int")

checks = [
    {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}},
    {"criticality": "warn", "check": {"function": "is_in_range", "arguments": {"column": "qty", "min_limit": 1, "max_limit": 10}}},
]
good, bad = engine.apply_checks_by_metadata_and_split(df, checks)
print("GOOD"); good.show(truncate=False)
print("BAD");  bad.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answers (observed: your workspace on serverless, and the sandbox on pyspark 3.5.1; both agree)
# MAGIC * **Good** frame: `(1, 5)` and `(2, 50)`. Only rows with an **error** are taken out of the good frame; a row with just a warning stays in it.
# MAGIC * **Bad** frame: `(2, 50)` with `_warnings = [qty_not_in_range]` and `(NULL, 3)` with `_errors = [id_is_null]`. The bad frame holds every row that has an error OR a warning.
# MAGIC * So a **warning-only row appears in BOTH frames**. Do not read "bad" as "rejected": for a reject count, filter `_errors IS NOT NULL`.
# MAGIC * An earlier version of this notebook said the good frame holds only `(1, 5)`. That was wrong: it was written from the bad frame alone, and the first workspace run showed it.
# MAGIC * The result columns are `_errors` and `_warnings` (arrays of structs: name, message, columns, filter, function, run_time, user_metadata).
# MAGIC
# MAGIC **Compare with our engine:** our silver stage has actions per rule (`quarantine`, `warn`, `dedupe`, `standardize`); `warn` there logs and keeps the row, which is also what DQX's good frame does with a warning row; the difference is that DQX lists that row in the bad frame as well. DQX has two criticalities (`error`, `warn`).
