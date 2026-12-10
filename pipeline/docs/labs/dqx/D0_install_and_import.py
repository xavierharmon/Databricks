# Databricks notebook source
# MAGIC %md
# MAGIC # D0. Can DQX install and import on this workspace?
# MAGIC Lab: `docs/labs/DQX_LAB.md`. Run on **serverless**. This notebook changes nothing in your catalog.
# MAGIC
# MAGIC **Predict first:** will `pip` reach PyPI from Free Edition? (Free Edition limits outbound internet to trusted domains.)
# MAGIC
# MAGIC **Pass:** the last cell prints `IMPORT OK` and four versions. **Fail:** paste the pip error text (a blocked-domain or timeout message is the finding).

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from importlib.metadata import version, PackageNotFoundError

for pkg in ("databricks-labs-dqx", "datacontract-cli", "pyspark", "databricks-sdk"):
    try:
        print(f"{pkg:22s} {version(pkg)}")
    except PackageNotFoundError:
        print(f"{pkg:22s} NOT INSTALLED")

from databricks.labs.dqx.engine import DQEngine                      # noqa: F401
from databricks.labs.dqx.profiler.generator import DQGenerator       # noqa: F401
from datacontract.data_contract import DataContract                  # noqa: F401
print("IMPORT OK")

# COMMAND ----------

# MAGIC %md
# MAGIC **Record:** the four versions above. The sandbox run that this lab was written against used DQX 0.17.2, datacontract-cli 1.2.12, pyspark 3.5.1 and databricks-sdk 0.175.0. A different DQX version can behave differently: if you see a surprise, write the version next to it.
