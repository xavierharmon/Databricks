# Databricks notebook source
# MAGIC %md
# MAGIC # G6. Read benchmark runs through the API and keep a history
# MAGIC The Evaluations tab keeps per-question detail for one week. This notebook reads runs through the Genie evaluation API (Beta) and appends one line per run and per question to a CSV that survives.
# MAGIC
# MAGIC * **Needs:** CAN EDIT on the Agent, the Agent's **space id** (the long id in its URL), and an Agent with benchmark questions.
# MAGIC * **By default it only READS.** Set `START_RUN = True` to start a run (each question costs Genie quota; about 5 questions a minute by API on Free Edition according to a community post).
# MAGIC * Not run by me: designed from the API reference, not proven. If the first call fails, paste the status and message: that is the answer to "is the API available to me".

# COMMAND ----------

import csv, datetime, os, time
from databricks.sdk import WorkspaceClient

SPACE_ID = ""            # paste the Agent's space id here
START_RUN = False        # True starts a NEW run on all benchmark questions
LAB = "/Volumes/pipeline_mlb_dev/governance/pipeline/lab/genie"
os.makedirs(LAB, exist_ok=True)
api = WorkspaceClient().api_client
assert SPACE_ID, "paste the space id first"

def get(path, **q):
    return api.do("GET", f"/api/2.0/genie/spaces/{SPACE_ID}/{path}", query=q or None)

# COMMAND ----------

if START_RUN:
    run = api.do("POST", f"/api/2.0/genie/spaces/{SPACE_ID}/eval-runs", body={})
    run_id = run["eval_run_id"]
    print("started", run_id)
    while True:
        r = get(f"eval-runs/{run_id}")
        print(r["eval_run_status"], f"{r['num_done']}/{r['num_questions']}")
        if r["eval_run_status"] in ("DONE", "EVALUATION_CANCELLED", "EVALUATION_TIMEOUT"):
            break
        time.sleep(20)
else:
    runs = get("eval-runs", page_size=10).get("eval_runs", [])
    for r in runs:
        print(r["eval_run_id"], r["eval_run_status"], "questions", r["num_questions"], "correct", r["num_correct"],
              "review", r["num_needs_review"], "done", r["num_done"])
    run_id = runs[0]["eval_run_id"] if runs else None
print("using run", run_id)

# COMMAND ----------

assert run_id, "no run to read"
summary = get(f"eval-runs/{run_id}")
results = get(f"eval-runs/{run_id}/results", page_size=100).get("eval_results", [])
stamp = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
lines = []
for res in results:
    d = get(f"eval-runs/{run_id}/results/{res['result_id']}")
    lines.append(dict(logged_at=stamp, run_id=run_id, run_status=summary["eval_run_status"], num_questions=summary["num_questions"],
                      num_correct=summary["num_correct"], num_needs_review=summary["num_needs_review"], num_done=summary["num_done"],
                      question=res["question"], result_status=d.get("eval_run_status"), assessment=d.get("assessment"),
                      manual=d.get("manual_assessment"), reasons="|".join(d.get("assessment_reasons") or [])))
for x in lines:
    print(f"{x['assessment'] or '-':13s} {x['reasons'][:50]:50s} {x['question'][:70]}")

out = f"{LAB}/benchmark_log.csv"
new = not os.path.exists(out)
with open(out, "a", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(lines[0]) if lines else ["empty"])
    if new:
        w.writeheader()
    w.writerows(lines)
print("appended", len(lines), "rows to", out)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading it
# MAGIC * `num_correct / num_questions` is only meaningful when `num_done == num_questions` and `num_needs_review == 0`.
# MAGIC * A question with no reference SQL shows `NEEDS_REVIEW` until you judge it in the UI; after a manual assessment `manual` is true and `reasons` is empty.
# MAGIC * Keep this CSV: the Evaluations tab drops the per-question response after a week.
