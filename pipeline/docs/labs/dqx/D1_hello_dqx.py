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
# MAGIC ## Answers (sandbox, DQX 0.17.2)
# MAGIC * **Good** frame: only `(1, 5)`.
# MAGIC * **Bad** frame: `(2, 50)` with `_warnings = [qty_not_in_range]` and `(NULL, 3)` with `_errors = [id_is_null]`.
# MAGIC * So in the split, a **warning row goes to the bad frame too** in this version: "warn" does not mean "kept in good". If your output differs, that is a finding about your DQX version: paste it.
# MAGIC * The result columns are `_errors` and `_warnings` (arrays of structs: name, message, columns, filter, function, run_time, user_metadata).
# MAGIC
# MAGIC **Compare with our engine:** our silver stage has actions per rule (`quarantine`, `warn`, `dedupe`, `standardize`); `warn` there logs and keeps the row. DQX has two criticalities (`error`, `warn`) and the split decides placement.
