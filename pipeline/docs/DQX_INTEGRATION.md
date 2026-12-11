# DQX in the pipeline: shadow check, reject outbox and trend views (Update 22)

Status, stated plainly: everything here was built and tested in a Linux sandbox (local Spark, DQX 0.17.2) against the real FBL pipeline output. **Nothing in this update has run in your Databricks workspace.** Run the one-off proof Job (section 3) before you touch the real Job.

## 1. What this update does and does not do

| | |
|---|---|
| **Does** | Runs DQX beside our engine on the same rows and tells you, rule by rule, whether it flags the same rows (`dqx` task). Writes the rows our engine rejected back out as one CSV per entity, with the reason in words, so the source can fix them (`outbox` task). Adds views for reject rate over time and DQX agreement. |
| **Does not** | Change how any table is built, which rows are rejected, or what is published. It does not replace our engine, change a contract, or deliver the outbox file to the source (it produces the file and logs it; getting it to the owner is yours). |
| **Why this step first** | Replacing the engine is only safe once the two agree on your data. The shadow check produces that evidence every run. Section 8 lists what comes next. |

## 2. What was added

```
 contracts --compile--> governance.dq_rules ----------------+
                                                             |
 bronze --typing SELECT (from contracts)--> typed rows       |
                                              |              |
                  our engine (unchanged)  <---+---> adapter translates rules ---> DQX
                       |                                                        |
          silver + governance.dq_quarantine                            flags per rule
                       |                                                        |
        +--------------+---------------+                    compare, rule by rule (same rows, after our dedupe)
        |                              |                                         |
  `outbox` task                  v_dq_trend views                     governance.dqx_comparison, v_dqx_agreement
  CSV per entity WITH reasons    reject rate over time
  + governance.dq_outbox_log
```

| Piece | Where | What it is |
|---|---|---|
| Rule translator | `src/lib/dqx_adapter.py` | Turns our compiled rules into DQX checks. Pure Python (no Spark, no DQX import). Pins the DQX version. |
| Shadow comparison | `src/lib/dqx_shadow.py` | Runs both engines on the same rows and compares. Uses our engine's own predicates, so "ours" is exactly what the pipeline decides. |
| Reject outbox | `src/lib/dq_outbox.py` | Builds the per-entity reject files and the log. |
| Tools | `tools/dqx_check.py`, `tools/reject_outbox.py` | Command lines, run as `run_tool.py dqx` and `run_tool.py outbox`. |
| Job tasks | `resources/tix_platform.job.yml` | `dqx` (own environment, DQX pinned) and `outbox`, both after `pipeline`, nothing depends on them. |
| One-off proof Job | `deploy/dqx_proof.job.yml` | Proves DQX installs through a Job environment and runs from a script task. |
| Tables | `governance.dqx_comparison`, `governance.dq_outbox_log` | Created by the existing governance setup. |
| Views | `governance.v_dq_trend`, `v_dq_rule_trend`, `v_dqx_agreement` | Reject rate per run, violation rate per rule per run, latest DQX agreement per table. |

### What the translator covers (your 150 current rules)

| Rule type | Rules | DQX check | Status |
|---|---|---|---|
| `not_null` | 16 | `is_not_null_and_not_empty` (trim) per column | translated |
| `no_nulls` | 14 | `is_not_null` per column | translated |
| `allowed_values` | 18 | `sql_expression` | translated |
| `range` | 11 | `sql_expression` | translated |
| `custom` | 19 | `sql_expression` | translated |
| `referential` | 20 | `foreign_key` | translated |
| `unique_strict` | 15 | `is_unique` | translated |
| `unique` | 14 | none | **not translated**: keeps the FIRST copy; DQX flags every copy |
| `exact_duplicate` | 16 | none | **not translated**: an action (dedupe), DQX does not remove rows |
| `standardized` | 3 | none | **not translated**: an action, DQX does not rewrite |
| `sql_audit` | 3 | none | not translated: a whole-table audit |
| `join_check` | 1 | none | not translated: not built yet |

**113 of 150 translate** (95 of the 115 silver rules). A test pins these numbers, and another fails if a rule type appears in a contract that is neither translated nor listed with a reason.

## 3. First run: the one-off proof Job (do this before editing the real Job)

1. Unzip `Databricks_22.zip` over your repo, run `py -m pytest -m "not spark"` (see section 7 for the expected count), and sync to the Volume (`sync_to_volume`).
2. Run `tix-platform` once so bronze, silver and `governance.dq_rules` are current.
3. Jobs, Create job, menu, Edit as YAML, paste what is under `resources:` in `deploy/dqx_proof.job.yml`. Run it (no parameters).
4. Read the two tasks:

| Task | Pass looks like | Fail looks like |
|---|---|---|
| `dqx_check` | Prints `DQX shadow check, run ..., DQX 0.17.2`, a coverage line, a table per entity and `result: N rules agree, 0 differ, M not translated`, then `wrote N rows to governance.dqx_comparison` | Fails before printing anything: the Job environment could not install DQX. Paste the task's error text. That is the answer to "does a Job environment accept this dependency on Free Edition". |
| `outbox_check` | Prints one line per entity with rejects, and `outbox: N rows in M files` | `no open rejected rows ...` is fine if the run rejected nothing |

5. Delete the proof Job when you are done.

What the sandbox showed on the seed-7 FBL data (your numbers should match for FBL; tix uses other generator settings in your Job):

| Entity | Rows after dedupe | Rules | Agree | Differ | Not translated |
|---|---|---|---|---|---|
| batting | 83 | 12 | 11 | 0 | 1 |
| player | 41 | 11 | 9 | 0 | 2 |
| team | 14 | 8 | 5 | 0 | 3 |

25 rules agree, 0 differ. The outbox wrote 6 team, 10 player and 30 batting rows: the same as the answer key's rejects.

## 4. Putting it in the real Job

Only after the proof Job passed. The repo file `resources/tix_platform.job.yml` already has both tasks and the `Dqx` environment. Apply it the way you applied earlier Job changes (bind, or paste the new `dqx` and `outbox` task blocks and the `Dqx` environment under Edit as YAML).

* `dqx` uses its **own** environment, `Dqx`, with `databricks-labs-dqx==0.17.2`. No other task installs DQX, so a failed install cannot touch them.
* If the `Dqx` environment cannot be built, the `dqx` task fails at start-up and the Job ends red (your failure alert fires), although nothing else was affected. **To remove it: delete the `dqx` task and the `Dqx` environment. Nothing else changes.**
* `outbox` has no extra dependency.
* Both tasks pass `--run-id {{job.run_id}}`, the same id the pipeline stamps on its rows.
* **Changing the DQX version** means changing it in three places that a test keeps equal: `DQX_VERSION` in `src/lib/dqx_adapter.py`, the `Dqx` environment in the Job file, and `deploy/dqx_proof.job.yml`. Run the equivalence tests (section 7) against the new version first.

## 5. Reading the results

`governance.dqx_comparison`, one row per rule per run:

| Column | Meaning |
|---|---|
| `status` | `agree` (same rows flagged), `differ` (they disagree), `not_translated` (see `note`) |
| `ours_rows`, `dqx_rows`, `both_rows` | rows flagged by our engine, by DQX, by both |
| `ours_only` | flagged by us, not by DQX: **DQX would let these through** |
| `dqx_only` | flagged by DQX, not by us: DQX is stricter, or the translation differs |
| `rows_checked` | rows both engines saw (after our dedupe step) |

## 6. Example use cases

**UC1. Is DQX in line with our engine after this run?**
```sql
SELECT * FROM pipeline_mlb_dev.governance.v_dqx_agreement ORDER BY table_name;
```
Zero in `differ`, `ours_only_rows` and `dqx_only_rows` means DQX would have made the same decisions for every rule it can express.

**UC2. A rule differs: which rows, and why?**
```sql
SELECT table_name, rule_id, rule_type, action, ours_rows, dqx_rows, ours_only, dqx_only, note
FROM pipeline_mlb_dev.governance.dqx_comparison
WHERE status = 'differ' AND run_id = (SELECT run_id FROM pipeline_mlb_dev.governance.dqx_comparison ORDER BY checked_at DESC LIMIT 1);
```
Then in a notebook, to see the rows themselves:
```python
import sys; sys.path.insert(0, "/Volumes/pipeline_mlb_dev/governance/pipeline/code/lakehouse.zip")
from lib import dqx_shadow as S
from lib.dq_engine import load_rules
# typed = the typing SELECT of the silver stage (see lakehouse/stages/silver.py); rules = load_rules(spark, "silver", "team")
df = S.dedupe_frame(typed, rules)
ours, dqx = S.ours_flags(spark, df, rules), S.dqx_flags(spark, df, rules)[0]
ours.join(dqx, ["row_id", "rule_id"], "left_anti").show()      # flagged by us, missed by DQX
```

**UC3. Send the rejected rows back to the owner, with the reasons.**
The `outbox` task writes `<pipeline-root>/outbox/<entity>/<run_id>_rejects.csv`. Columns: `reject_run_id`, `reject_row_id`, `reject_rule_ids`, `reject_reasons` (the rule descriptions in words), then the original fields exactly as delivered. Example (team, from the sandbox):
```
reject_run_id,reject_row_id,reject_rule_ids,reject_reasons,team_id,team_name,...
labs-check,9,TEAM-002,TEAM-002: team_id must identify exactly one team. Conflicting duplicates are rejected for human review,T09,Summit Peaks,...
```
Track what was sent:
```sql
SELECT * FROM pipeline_mlb_dev.governance.dq_outbox_log ORDER BY created_at DESC;
UPDATE pipeline_mlb_dev.governance.dq_outbox_log SET status = 'sent', note = 'mailed to the team data owner' WHERE run_id = '<run id>' AND entity = 'team';
```
When the source has re-delivered corrected rows, close the quarantine rows yourself (the columns exist for this; nothing automates it):
```sql
UPDATE pipeline_mlb_dev.governance.dq_quarantine SET status = 'closed', fix_notes = 'corrected rows re-delivered'
WHERE run_id = '<run id>' AND source_table = 'team' AND disposition = 'rejected';
```
The outbox only sends rows that are still `open`, so closed rows are not sent again. The file contains the rejected rows as delivered, possibly personal data: treat `outbox/` like the landing folder.

**UC4. How many bad records, over time?**
```sql
SELECT table_name, checked_at, rows_in, rows_rejected, reject_rate
FROM pipeline_mlb_dev.governance.v_dq_trend WHERE layer = 'silver' ORDER BY table_name, checked_at;
-- which rules drive it
SELECT table_name, rule_id, action, violations, violation_rate FROM pipeline_mlb_dev.governance.v_dq_rule_trend
WHERE run_id = (SELECT run_id FROM pipeline_mlb_dev.governance.dq_table_stats ORDER BY checked_at DESC LIMIT 1) AND violations > 0 ORDER BY violation_rate DESC;
-- a simple alert: any table above 5 percent rejected in the latest run
SELECT * FROM pipeline_mlb_dev.governance.v_dq_trend
WHERE run_id = (SELECT run_id FROM pipeline_mlb_dev.governance.dq_table_stats ORDER BY checked_at DESC LIMIT 1) AND reject_rate > 0.05;
```
**Read the curve with care:** the pipeline reloads whole files every run, so the same bad rows are rejected again in each run. A flat line means the same deliveries, not "no new defects". Counting only NEW bad rows needs incremental loads (section 8).

**UC5. How much of our rule set could DQX carry?**
```sql
SELECT rule_type, status, count(*) AS rules FROM pipeline_mlb_dev.governance.dqx_comparison
WHERE run_id = (SELECT run_id FROM pipeline_mlb_dev.governance.dqx_comparison ORDER BY checked_at DESC LIMIT 1) GROUP BY rule_type, status ORDER BY rule_type;
```
This is the evidence for the "DQX versus our engine" decision: the types that stay `not_translated` are the ones our engine must keep.

**UC6. I added a rule to a contract: what does DQX make of it?**
Edit the contract, run `py tools\contract_tool.py lint`, sync, run the Job. The next `dqx_comparison` shows the new rule as `agree`, `differ` or `not_translated` with the reason. A `differ` is a translation to fix before anyone trusts DQX for that type.

## 7. Tests

| File | Tier | What it pins |
|---|---|---|
| `tests/test_dqx_adapter.py` | A (no Spark) | The shape of every translation, criticality mapping, rule identity, the pinned coverage (113 of 150), an unknown rule type is noticed, the adapter imports no Spark or DQX, the Job wiring (report-only, own pinned environment, same version everywhere), the tool registry and the governance objects |
| `tests/test_dqx_check_cli.py` | A (needs pyspark installed) | DQX missing: exit 0 and a message, exit 1 with `--require-dqx`; the entity scope follows the contracts |
| `tests/test_dqx_equivalence.py` | B (local Spark and DQX) | For every translated type, DQX flags exactly the rows our engine flags (NULL, blank, boundary, NULL keys, duplicates, missing parent); a wrong translation is reported as `differ`. Skipped when DQX is not installed |
| `tests/test_dq_outbox.py` | B (local Spark) | Only open rejected rows of the run, reasons in words, accents and commas, idempotent, size guard, nothing changed in quarantine |

Run them: `py -m pytest -m "not spark"` for Tier A. For the Tier B files: `py -m pip install databricks-labs-dqx==0.17.2` and `py -m pytest tests/test_dqx_equivalence.py tests/test_dq_outbox.py`. Without DQX installed the equivalence tests skip, which is expected: DQX is installed only in the Job environment `Dqx`.

Each guard was broken on purpose in the sandbox and failed: a wrong range bound, a not-null check without trimming, an inverted allowed-value list, NULL keys treated as equal, a wrong criticality, a version mismatch, an untranslatable type pretended to translate, an outbox that ignores status, one that is not idempotent, and a shadow run that skips our dedupe step. (One guard was too weak at first, NULL keys, and the test data was strengthened.)

## 8. What this update does not do, and what comes next

* **It does not switch engines.** The next step is to implement the same function our stages call today (`dq_engine.apply_rules`, called from silver and gold) on top of DQX, behind a flag, so both can run side by side. That should wait until `dqx_comparison` has shown agreement on your Databricks data for a few runs.
* **Contracts are unchanged.** Rules are still written for our engine; DQX reads them through the translator. Writing rules as `engine: dqx` is a later choice (our lint already tolerates such entries with a warning).
* **`required: true` in source contracts** still means "column present in the file", which DQX reads as "not null". This does not affect the shadow check (it uses our compiled rules, not DQX's own contract reader), but it blocks using DQX's contract reader on source layers.
* **`unique` (keep the first copy)** is not translated. It needs a custom DQX check function.
* **The outbox only produces the file.** Delivery to the source and the response (re-delivery of corrected rows) are your process. Files are written through the driver: a run with more than 100,000 rejected rows for one entity stops with a clear error (`--max-rows`), by design.
* **Silver only.** Gold assertions and bronze checks are not compared.
* **Repeated rejects:** the same bad row is rejected again on every full reload, so the trend and the outbox contain recurring rows until loads are incremental. Telling new rejects from recurring ones (by a stable business key across runs) is a later step.
* **Not proven in Databricks:** a Job environment installing DQX on Free Edition; the tasks running from a script task; run times on your data.

## 9. Findings worth knowing

* DQX's `sql_expression` does not flag a row whose condition evaluates to NULL. The NULL guards in the adapter are explicit rather than required; a test shows that dropping one is harmless.
* DQX's `is_unique` flags every row of a duplicate group; our `unique` keeps the first. With `nulls_distinct` left at its default, NULL keys are never duplicates, which matches our engine; the test data includes two rows with the same NULL-containing key to prove it.
* Passing a list of strings to DQX's `is_in_list` through metadata failed in the sandbox ("column `L` cannot be resolved"), so allowed values are written as a SQL expression.
* A DQX row with only a warning stays in the good frame AND appears in the bad frame (seen in your D1 run); the comparison counts warnings and errors alike, because our engine flags both.

## 10. Files changed (for the handbook)

| Status | File | Purpose |
|---|---|---|
| added | `src/lib/dqx_adapter.py` | Rule translator and DQX version pin |
| added | `src/lib/dqx_shadow.py` | Shadow comparison and the `dqx_comparison` DDL |
| added | `src/lib/dq_outbox.py` | Reject outbox and the `dq_outbox_log` DDL |
| added | `tools/dqx_check.py` | The `dqx` tool |
| added | `tools/reject_outbox.py` | The `outbox` tool |
| added | `deploy/dqx_proof.job.yml` | One-off Job that proves the DQX environment |
| added | `docs/DQX_INTEGRATION.md` | This guide |
| added | `tests/test_dqx_adapter.py` | Tier A: translation, coverage, Job wiring |
| added | `tests/test_dqx_check_cli.py` | Tier A: tool behaviour |
| added | `tests/test_dqx_equivalence.py` | Tier B: DQX versus our engine, per rule type |
| added | `tests/test_dq_outbox.py` | Tier B: the outbox |
| changed | `lakehouse/governance.py` | Two tables and three views in the setup |
| changed | `run_tool.py` | Registers `dqx` and `outbox` |
| changed | `tools/build_runner_kit.py` | Ships the two tools in `lakehouse.zip` |
| changed | `resources/tix_platform.job.yml` | `dqx` and `outbox` tasks, `Dqx` environment |
| changed | `README.md`, `docs/PROJECT_CHANGES.md` | Pointer and change-log entry |
