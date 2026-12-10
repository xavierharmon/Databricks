# Databricks notebook source
# MAGIC %md
# MAGIC # G2 (prep). Do the reference SQL and the metric views agree? No Genie involved.
# MAGIC Run this BEFORE you add any benchmark to an Agent. It answers: "is my gold SQL right, and does `MEASURE()` agree with it?"
# MAGIC
# MAGIC * Reads `questions.csv` (upload it to the lab folder below first; it is not synced).
# MAGIC * Runs each group's `gold_sql` (plain SQL on the gold tables) and `measure_sql` (the metric view) and compares them the way a Chat-mode benchmark does: row order ignored, numbers equal to **4 significant digits**.
# MAGIC * Read-only. Uses no Genie quota.
# MAGIC
# MAGIC **Predict first:** how many of the 23 answerable and edge groups will MATCH? (Sandbox: all 23 gold SQL statements run and have the expected columns on the seed-7 fixture; the `MEASURE()` side cannot run outside Databricks, so a MATCH here is the first workspace proof.)
# MAGIC
# MAGIC A MISMATCH has two possible causes: the metric view drifted from its definition, or the gold SQL is wrong. Decide which BEFORE touching either. If you ran the default seed-7 generator, compare `seed7_result` too.

# COMMAND ----------

import csv, math, os

CATALOG = "pipeline_mlb_dev"
LAB = "/Volumes/pipeline_mlb_dev/governance/pipeline/lab/genie"
os.makedirs(LAB, exist_ok=True)
path = f"{LAB}/questions.csv"
assert os.path.exists(path), f"upload docs/labs/genie/questions.csv to {LAB} first"
rows = list(csv.DictReader(open(path, encoding="utf-8")))
groups = {}
for r in rows:
    groups.setdefault(r["group"], r)
print(len(rows), "questions,", len(groups), "groups")

def norm(v):
    if v is None:
        return "NULL"
    try:
        x = float(v)
        return "0" if x == 0 else f"{x:.4g}"
    except (TypeError, ValueError):
        return str(v)

def run(sql):
    sql = sql.replace("{{catalog}}", CATALOG)
    return sorted(tuple(norm(v) for v in row) for row in spark.sql(sql).collect())

# COMMAND ----------

report = []
for g, r in groups.items():
    if not r["gold_sql"]:
        continue
    try:
        gold = run(r["gold_sql"])
    except Exception as e:      # noqa: BLE001
        report.append((g, "GOLD SQL ERROR", str(e)[:120])); continue
    try:
        meas = run(r["measure_sql"])
    except Exception as e:      # noqa: BLE001
        report.append((g, "MEASURE SQL ERROR", str(e)[:120])); continue
    # the view may return columns in another order; compare the multiset of values per row
    same = sorted(sorted(x) for x in gold) == sorted(sorted(x) for x in meas)
    report.append((g, "MATCH" if same else "MISMATCH", f"gold={gold[:3]} view={meas[:3]}"))
for g, status, detail in report:
    print(f"{g:4s} {status:18s} {detail[:140]}")
print(sum(1 for _, s, _ in report if s == "MATCH"), "of", len(report), "match")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading a MISMATCH
# MAGIC * **GOLD SQL ERROR:** a column or table the SQL names does not exist in your catalog. Paste the error.
# MAGIC * **MEASURE SQL ERROR:** the view is missing, or `MEASURE()` is used differently from what Databricks allows. Paste the error.
# MAGIC * **MISMATCH on I2:** expected to be the most fragile, because its gold SQL reads the precomputed `closed_ever` flag (see the note in the CSV).
# MAGIC * **MISMATCH on a ratio (S5, E1, E2):** check whether the difference is only precision (4 significant digits should hide that) or a real formula difference.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paste-ready SQL for the benchmark UI (core tier, one block per question)
# MAGIC The Benchmarks tab takes one question at a time: the question text and, in **SQL Answer**, the reference SQL. Do NOT also add these as example SQL in the Agent: Genie can reuse examples, which would make the benchmark measure memory.

# COMMAND ----------

for r in rows:
    if r["tier"] == "core":
        print(f"-- {r['id']}  [{r['kind']}]  {r['question']}")
        print(r["gold_sql"].replace("{{catalog}}", CATALOG) if r["gold_sql"] else f"-- no SQL (manual review). Evaluation note: {r['evaluation_note']}")
        print()
