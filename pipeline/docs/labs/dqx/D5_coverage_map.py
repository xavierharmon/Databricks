# Databricks notebook source
# MAGIC %md
# MAGIC # D5. Coverage map: our rule families versus DQX check functions
# MAGIC Read-only. Counts rule families straight from the synced contracts and lists every DQX check function that exists in the installed version, so you can fill the last two columns of the table in `docs/labs/DQX_LAB.md` section 5 from evidence.
# MAGIC
# MAGIC **Sandbox counts (non-Lahman contracts):** `fbl-dq-engine` 150 rules: referential 20, custom 19, allowed_values 18, exact_duplicate 16, not_null 16, unique_strict 15, no_nulls 14, unique 14, range 11, sql_audit 3, standardized 3, join_check 1. Plus 23 `fbl-semantic-checks` and 19 library `rowCount` entries. Actions on our rules: quarantine 95, fail 35, dedupe 16, standardize 3, warn 1.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import collections, glob
import yaml

PIPELINE_ROOT = "/Volumes/pipeline_mlb_dev/governance/pipeline"
fam, act = collections.Counter(), collections.Counter()
for f in glob.glob(f"{PIPELINE_ROOT}/contracts/**/*.yaml", recursive=True):
    if "lahman" in f:
        continue
    d = yaml.safe_load(open(f, encoding="utf-8"))
    for s in d.get("schema", []):
        qs = list(s.get("quality") or []) + [q for p in s.get("properties", []) for q in (p.get("quality") or [])]
        for q in qs:
            im = q.get("implementation") if isinstance(q.get("implementation"), dict) else {}
            fam[(q.get("engine"), im.get("rule_type"), q.get("type"), q.get("metric"))] += 1
            if im.get("action"):
                act[im["action"]] += 1
for k, v in sorted(fam.items(), key=lambda x: -x[1]):
    print(v, k)
print("actions:", dict(act))

# COMMAND ----------

from databricks.labs.dqx import check_funcs
names = sorted(n for n in dir(check_funcs) if n.startswith(("is_", "has_", "regex", "sql_", "foreign", "compare")))
print(len(names), "DQX check functions in this version")
print(names)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Candidate mapping (names verified to exist in DQX 0.17.2 in the sandbox; whether each does what our rule does is for you to read in the DQX reference)
# MAGIC | Our rule family | Candidate DQX function | Our action | Can DQX do the action? |
# MAGIC |---|---|---|---|
# MAGIC | not_null, no_nulls | `is_not_null`, `is_not_null_and_not_empty` | quarantine / fail | flag and split: yes |
# MAGIC | unique, unique_strict | `is_unique` | quarantine / fail | flag: yes |
# MAGIC | allowed_values | `is_in_list`, `is_not_null_and_is_in_list`, `regex_match` | quarantine / standardize | flag: yes |
# MAGIC | range | `is_in_range`, `is_not_in_range` | quarantine / fail | flag: yes |
# MAGIC | referential | `foreign_key` | quarantine / fail | flag: yes (needs a reference table) |
# MAGIC | exact_duplicate | `is_unique` over all columns detects; nothing removes | dedupe | **no** |
# MAGIC | standardized | `has_valid_string_case` detects; nothing rewrites | standardize | **no** |
# MAGIC | sql_audit, join_check, custom | `sql_query`, `sql_expression`, `foreign_key` | audit / fail | case by case |
# MAGIC | semantic checks (reconcile, exprHash, bounds, expect) | none | | **no** |
# MAGIC
# MAGIC Mark each row "same", "partial" or "none" after reading the DQX check reference for the listed function.
