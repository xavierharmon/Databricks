# Databricks notebook source
# MAGIC %md
# MAGIC # D6. Put an explicit DQX rule into a COPY of the contract
# MAGIC Works only on the copy in the lab folder. The real contract is never touched.
# MAGIC
# MAGIC **Predict first:** after adding one `engine: dqx` entry to the quality list of the team schema, (a) does the generator return it, (b) do the 8 existing results change, (c) does `datacontract lint` still pass?
# MAGIC
# MAGIC Before you ever put an `engine: dqx` entry into the REAL repo contracts, check in the sandbox that `tools/contract_tool.py lint` and the runner tolerate it. This notebook does not tell you that.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import collections
import yaml
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.profiler.generator import DQGenerator
from datacontract.data_contract import DataContract

LAB = "/Volumes/pipeline_mlb_dev/governance/pipeline/lab/dqx"
src, dst = f"{LAB}/fbl_silver_team.yaml", f"{LAB}/fbl_silver_team_explicit.yaml"

doc = yaml.safe_load(open(src, encoding="utf-8"))
schema = doc["schema"][0]
schema.setdefault("quality", []).append({
    "type": "custom", "engine": "dqx",
    "description": "Founded year must be between 1850 and 2100 (lab rule, not in the real contract).",
    "implementation": {"name": "founded_year_plausible", "criticality": "error",
                       "check": {"function": "sql_expression",
                                 "arguments": {"expression": "CAST(founded_year AS INT) BETWEEN 1850 AND 2100",
                                               "columns": ["founded_year"], "msg": "founded_year outside 1850-2100"}}}})
yaml.safe_dump(doc, open(dst, "w", encoding="utf-8"), sort_keys=False)
print("wrote", dst)

# COMMAND ----------

gen = DQGenerator(workspace_client=WorkspaceClient(), spark=spark)
before = gen.generate_rules_from_contract(contract_file=src, process_text_rules=False)
after = gen.generate_rules_from_contract(contract_file=dst, process_text_rules=False)
print("before", len(before), dict(collections.Counter(r["user_metadata"]["rule_type"] for r in before)))
print("after ", len(after), dict(collections.Counter(r["user_metadata"]["rule_type"] for r in after)))
print("new rule names:", sorted({r["name"] for r in after} - {r["name"] for r in before}))
print("lint:", DataContract(data_contract_file=dst).lint().result)

# COMMAND ----------

# MAGIC %md
# MAGIC Note: `founded_year` is a STRING in the source layer and an INT in silver. The expression casts, so it works on both. If `before` and `after` differ by more than one rule, paste both lists.
