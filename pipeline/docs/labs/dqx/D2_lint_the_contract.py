# Databricks notebook source
# MAGIC %md
# MAGIC # D2. Does an official ODCS validator accept our contract?
# MAGIC The repo's own notes say our ODCS structure was never validated with an official tool. This notebook does it for one contract, then for all of them.
# MAGIC
# MAGIC **Predict first:** our contracts say `apiVersion: v3.1.0`. Will `datacontract-cli` call `fbl_silver_team.yaml` valid? How many of the 51 non-Lahman contracts will pass?
# MAGIC
# MAGIC **Sandbox result (datacontract-cli 1.2.12, run on a Linux copy of the repo):** the team contract passes ("valid against ODCS v3.1.0") and all 54 pass (51 non-Lahman plus 3 Lahman). **Your workspace run:** the team contract passed and **51 of 51** non-Lahman contracts passed (this notebook skips the three Lahman ones).
# MAGIC
# MAGIC Reads contracts from the synced Volume (read-only). Copies one into the lab folder so later notebooks can edit a COPY.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import glob, os, shutil

PIPELINE_ROOT = "/Volumes/pipeline_mlb_dev/governance/pipeline"      # the synced runtime copy
LAB = f"{PIPELINE_ROOT}/lab/dqx"                                      # NOT a sync destination: sync never prunes or overwrites it
os.makedirs(LAB, exist_ok=True)

src = f"{PIPELINE_ROOT}/contracts/silver/fbl_silver_team.yaml"
dst = f"{LAB}/fbl_silver_team.yaml"
shutil.copy(src, dst)
print("copied to", dst)

# COMMAND ----------

from datacontract.data_contract import DataContract

def lint(path):
    run = DataContract(data_contract_file=path).lint()
    return str(run.result), [(str(c.result), c.name, c.reason) for c in run.checks]

print(lint(dst))

# COMMAND ----------

# MAGIC %md
# MAGIC ## All contracts (skips the three Lahman ones: they are held, not run)

# COMMAND ----------

files = sorted(glob.glob(f"{PIPELINE_ROOT}/contracts/**/*.yaml", recursive=True))
results = {}
for f in files:
    if "lahman" in f:
        continue
    try:
        results[f] = lint(f)[0]
    except Exception as e:          # noqa: BLE001
        results[f] = f"ERROR {type(e).__name__}: {str(e)[:200]}"
passed = [f for f, r in results.items() if r.endswith("passed")]
print(f"{len(passed)} of {len(results)} passed")
for f, r in results.items():
    if not r.endswith("passed"):
        print("NOT PASSED", f.replace(PIPELINE_ROOT, ""), r)

# COMMAND ----------

# MAGIC %md
# MAGIC **What this does and does not tell you.** A pass means the YAML is a valid ODCS v3.1.0 document. It does NOT mean DQX can generate rules from it (see D3: five semantic contracts lint clean and still fail rule generation because they lack `physicalType`), and it says nothing about our custom `fbl-dq-engine` rules, which are free-form `custom` entries by design.
