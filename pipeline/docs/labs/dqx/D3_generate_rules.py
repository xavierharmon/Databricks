# Databricks notebook source
# MAGIC %md
# MAGIC # D3. Generate DQX rules from our contracts
# MAGIC **Predict first** (for `fbl_silver_team.yaml`, which has 8 columns, all `required: true`, plus 8 rules written for our own engine):
# MAGIC 1. How many rules does DQX generate in total?
# MAGIC 2. How many of each `rule_type` (`predefined`, `schema_validation`, `explicit`, `metric`)?
# MAGIC 3. Will any of our `fbl-dq-engine` rules turn into DQX rules?
# MAGIC 4. Will it generate a uniqueness rule from `primaryKey: true`?
# MAGIC
# MAGIC **Observed in your workspace (D3 run, serverless) and in the sandbox, which agree:** 8 rules = 1 `schema_validation` + 7 `predefined`; 0 explicit; 0 from our engine rules; no uniqueness rule. Over all 51 non-Lahman contracts: 46 generate, **5 fail** (the semantic contracts: `physicalType is required`). Totals: 46 `has_valid_schema`, 368 `is_not_null`, 19 `sql_query` (our `rowCount` library metric on source contracts), 0 explicit, 0 `is_unique`.
# MAGIC
# MAGIC Not yet run in your workspace. Read-only.

# COMMAND ----------

# MAGIC %pip install -q 'databricks-labs-dqx[datacontract]'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import collections, glob
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.profiler.generator import DQGenerator

PIPELINE_ROOT = "/Volumes/pipeline_mlb_dev/governance/pipeline"
gen = DQGenerator(workspace_client=WorkspaceClient(), spark=spark)

def generate(path, **kw):
    return gen.generate_rules_from_contract(contract_file=path, process_text_rules=False, **kw)

rules = generate(f"{PIPELINE_ROOT}/lab/dqx/fbl_silver_team.yaml")          # the copy made in D2
print("TOTAL", len(rules), dict(collections.Counter(r["user_metadata"]["rule_type"] for r in rules)))
for r in rules:
    print(f"  {r['name']:34s} {r['check']['function']:18s} {r['criticality']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Every non-Lahman contract (takes a minute or two; each file is parsed and validated)

# COMMAND ----------

import logging

# DQX logs one WARNING per rule it cannot use ("Skipping type 'custom' ... engine 'fbl-dq-engine' is not supported"). Over 51 contracts
# that is hundreds of lines and the notebook output gets truncated, so count them quietly instead.
import databricks.labs.dqx.datacontract.contract_rules_generator as _g

class SkipCounter(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.by_engine, self.current = collections.Counter(), 0
    def emit(self, record):
        msg = record.getMessage()
        if "Skipping type" in msg:
            m = re.search(r"engine '([^']+)' is not supported", msg)
            self.by_engine[m.group(1) if m else "other"] += 1
            self.current += 1

import re
logger = logging.getLogger(_g.logger.name)
counter = SkipCounter()
logger.addHandler(counter)
was = logger.propagate
logger.propagate = False                      # keeps the warnings off the screen; the counter still sees them

rows, errors, skipped = [], [], {}
for f in sorted(glob.glob(f"{PIPELINE_ROOT}/contracts/**/*.yaml", recursive=True)):
    if "lahman" in f:
        continue
    name = f.replace(PIPELINE_ROOT + "/contracts/", "")
    counter.current = 0
    try:
        rs = generate(f)
        c = collections.Counter(r["user_metadata"]["rule_type"] for r in rs)
        fn = collections.Counter(r["check"]["function"] for r in rs)
        rows.append((name, len(rs), dict(c), dict(fn)))
    except Exception as e:          # noqa: BLE001
        errors.append((name, f"{type(e).__name__}: {str(e)[:160]}"))
    skipped[name] = counter.current
logger.propagate = was
logger.removeHandler(counter)

tot_types, tot_fn = collections.Counter(), collections.Counter()
for _, _, c, fn in rows:
    tot_types.update(c); tot_fn.update(fn)
print("generated:", len(rows), "files; failed:", len(errors))
print("by rule_type:", dict(tot_types))
print("by DQX function:", dict(tot_fn))
print("rules SKIPPED by DQX (one warning each), by engine:", dict(counter.by_engine))
print("skipped in the team silver contract:", skipped.get("silver/fbl_silver_team.yaml"))
for f, e in errors:
    print("FAILED", f, "->", e)

# COMMAND ----------

# MAGIC %md
# MAGIC ## What to notice
# MAGIC * `is_unique` never appears: DQX maps `unique: true`, and our schemas use `primaryKey`. Uniqueness lives in our `unique` and `unique_strict` rules.
# MAGIC * The `sql_query` rules are our `rowCount` **library metric** (`mustBeGreaterThan: 0` on the source contracts). That is the one place where our own contracts already speak standard ODCS that DQX understands.
# MAGIC * Our `fbl-dq-engine` rules produce nothing: DQX only reads `engine: dqx` entries. It does NOT drop them silently: it logs one WARNING per skipped entry that names its description (sandbox and your workspace agree: 8 skipped in the team contract; sandbox total over the 46 contracts that generate: 150, all `fbl-dq-engine`). The 23 `fbl-semantic-checks` entries sit in the 5 semantic contracts that fail to generate, so they are never reached.
# MAGIC * The five failures are `InvalidPhysicalTypeError`: schema validation needs a Unity Catalog `physicalType` on every property, and semantic contracts describe measures and have none. Pass `generate_schema_validation=False` to see whether they then generate (untested).
# MAGIC * `required: true` means different things in different layers: see D4.
