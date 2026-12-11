# Project change log (newest first)

**How updates are delivered.** Every update arrives as ONE zip of the whole repository (everything except `.git`), named `Databricks_N.zip`,
plus an entry in this file. You never apply single files. To apply an update:

```powershell
cd C:\Users\harmonx\Databricks\Databricks          # your repo root: the folder that holds pipeline\
git status                                           # note anything uncommitted before you start
Expand-Archive C:\path\to\Databricks_N.zip -DestinationPath C:\Users\harmonx\Databricks -Force
git status --short | Select-String '^\?\?|^ ?D'      # NEW and DELETED files only: the ones that matter most (see the note on line endings below)
cd pipeline
py -m pytest -m "not spark"                          # the newest entry below says how many tests to expect
py tools\sync_to_volume.py --dry-run                 # must not print STOPPED
cd ..
git add pipeline; git commit -m "<what this update did>"; git push origin main
```
`.git` is never in the zip, so your history and branches are untouched. Extracting adds and overwrites files; it deletes nothing.
At the start of each working session attach your latest zip: the update is built from YOUR files, not from an old snapshot.

---

## Update 22: 2026-12-11. DQX in the pipeline as a shadow check, a reject outbox and reject-rate views (no change to what the pipeline builds)
This zip is Update 21 (the labs) plus the items below. Apply it instead of 21. **No table the pipeline builds, no contract, no rule, no transform and no semantic view changed.** The new Job tasks only read, and write to their own governance tables and an `outbox/` folder.

**Why.** Your scope: check rules and custom expressions, quarantine / reject / warn bad data, send the bad records back to the source with the reason, and report how many there are over time. Replacing our engine with DQX is only safe once the two are shown to agree on your data, so this update builds the evidence and the missing pieces first: DQX runs beside our engine every run, rejected rows go back out with reasons, and there are views for the trend. The engine swap is a later step (docs/DQX_INTEGRATION.md section 8).

**What changed.** 11 files added, 6 changed, 0 removed. 261 real files after (250 before).
* Added `src/lib/dqx_adapter.py` (translates our compiled rules into DQX checks; pure Python; pins DQX 0.17.2), `src/lib/dqx_shadow.py` (runs both engines on the same rows and compares), `src/lib/dq_outbox.py` (writes rejected rows with reasons), `tools/dqx_check.py` and `tools/reject_outbox.py` (the `dqx` and `outbox` tools), `deploy/dqx_proof.job.yml` (a one-off Job that proves DQX installs and runs from a Job), `docs/DQX_INTEGRATION.md` (instructions, use cases, file list).
* Added tests: `tests/test_dqx_adapter.py` (29, Tier A), `tests/test_dqx_check_cli.py` (3, Tier A), `tests/test_dqx_equivalence.py` (11, Tier B, needs DQX), `tests/test_dq_outbox.py` (9, Tier B).
* Changed `lakehouse/governance.py` (two tables `dqx_comparison` and `dq_outbox_log`, three views `v_dq_trend`, `v_dq_rule_trend`, `v_dqx_agreement`), `run_tool.py` (registers `dqx` and `outbox`), `tools/build_runner_kit.py` (ships the two tools), `resources/tix_platform.job.yml` (tasks `dqx` and `outbox` after `pipeline`, new environment `Dqx` with DQX pinned), `README.md` (one line), this file.

**What to expect when you run it.**
* `py -m pytest -m "not spark"`: 230 passed here (Update 21: 198; plus 32). The 1 skipped is streamlit, not installed in my sandbox.
* The 20 new Tier B tests need DQX (`py -m pip install databricks-labs-dqx==0.17.2`); they skip without it, which is expected.
* The `dqx` task prints per entity: rows, rules, agree, differ, not translated, and writes one row per rule to `governance.dqx_comparison`. On the seed-7 FBL data in the sandbox: 25 rules agree, 0 differ, 6 not translated (batting 11/0/1, player 9/0/2, team 5/0/3).
* The `outbox` task writes `outbox/<entity>/<run_id>_rejects.csv` and a line in `governance.dq_outbox_log`. Sandbox: 6 team, 10 player, 30 batting rows (the answer key's rejects), plus the tix rejects.
* First time: run `deploy/dqx_proof.job.yml` as a one-off Job BEFORE editing the real Job (docs/DQX_INTEGRATION.md section 3).

**Verified in the sandbox (Linux, local Spark, DQX 0.17.2), NOT in Databricks.**
* **Equivalence.** For all seven translated rule types (not_null, no_nulls, allowed_values, range, custom, referential, unique_strict) DQX flags exactly the rows our engine flags, on a table built from NULLs, blanks, whitespace, boundaries, a NULL key, duplicate keys and a missing parent. 113 of the 150 rules in your contracts translate (95 of 115 silver rules); 37 do not, with a reason each (`unique`, `exact_duplicate`, `standardized`, `sql_audit`, `join_check`).
* **End to end on the real FBL pipeline output:** 25 rules agree, 0 differ; the outbox reproduces 6, 10 and 30 rejected rows; a second outbox call writes nothing; the tools run through `run_tool.py` from a freshly built `lakehouse.zip`.
* **Break-it-on-purpose** (each made a test fail): a wrong range bound, a not-null without trimming, an inverted allowed-value list, NULL keys treated as equal, a wrong criticality, a version mismatch between the adapter and the Job, an untranslatable type pretended to translate, an outbox that ignores status, an outbox that is not idempotent, a shadow run that skips our dedupe step. One mutation (NULL keys) was NOT caught at first, so the test data was strengthened with two rows sharing a NULL-containing key. The "wrong translation is reported" test first used a missing NULL guard and showed the guard is not needed (below), so it now uses a wrong boundary.

**Findings.**
* DQX's `sql_expression` does not flag a row whose condition evaluates to NULL; the NULL guards in the adapter are explicit, not required.
* DQX's `is_unique` flags every row in a duplicate group; our `unique` keeps the first copy, so `unique` is deliberately not translated.
* Passing a list of strings to DQX's `is_in_list` through metadata failed in the sandbox ("column `L` cannot be resolved"); allowed values are written as a SQL expression instead.
* The silver stage already stores each rejected row exactly as delivered (`_raw`); that is what makes the outbox possible without any change to silver.

**Not verified (needs your workspace).** That a Job environment installs DQX on Free Edition and that the tasks run from a script task (the proof Job answers this); run times on your data; the tix numbers (your Job generates tix data with other settings). If the `Dqx` environment cannot be built, the `dqx` task fails at start-up and the Job is red: delete the `dqx` task and the `Dqx` environment to remove it, nothing else changes.

**Open decisions.** (1) I took "reject" to mean the rows our engine writes with disposition `rejected` (our `quarantine` action) and sent those back; if you want a separate reject action, that is a contract and engine change. (2) The outbox produces the file and a log line; how it reaches the source is yours. (3) Whether to start translating `unique` (needs a custom DQX check function). (4) When to start the engine swap: after `dqx_comparison` shows agreement on your data for a few runs.

## Update 21: 2026-12-10. Labs: DQX, Genie Agents and benchmarks, and a catch matrix (no pipeline change)
This zip is Update 20 plus `docs/labs/` and two test files. Apply it instead of 20. **No pipeline code, contract, transform, SQL view, Job or sync setting changed.**

**Why.** Two tools are on the table that are not part of the pipeline: DQX (a Databricks Labs library that can read our ODCS contracts) and Genie Agents with benchmarks (a way to test how Genie interprets a question). The labs let you learn each one separately, then together, with predictions first and evidence pasted back.

**What changed.** 26 files added, 2 changed, 0 removed. 250 real files after (224 before).
* Added `docs/labs/`: `README.md`, `DQX_LAB.md`, `GENIE_AGENTS_LAB.md`, `CATCH_MATRIX_LAB.md`; `dqx/` notebooks D0 to D7; `genie/questions.csv` (59 questions in 28 groups), `genie/G2_gold_vs_measure.py`, `genie/G6_eval_api_and_log.py`, `genie/Genie_benchmarks_primer.md`; `catch_matrix/` J0 to J5 and J9 (SQL notebooks).
* Added `tests/test_labs.py` (16 tests, no Spark), `tests/test_labs_spark.py` (1 test, local Spark, a few seconds) and `tests/test_no_secrets.py` (13 tests, no Spark): **a repo-wide guard that fails if any file under the repository root contains token-shaped text** (Databricks personal access tokens, JWTs, bearer headers, AWS, GitHub, Slack and sk- keys, private keys, and quoted literals assigned to names like token, secret, password, api_key). It never prints the matched value, reads from the environment are allowed, and every pattern has a planted-secret test. A first draft of `test_labs.py` carried a made-up `dapi...` string to test its own guard; it is now built at run time, so no token-shaped text exists anywhere in the zip.
* Changed `README.md` (one line in Learn, CRLF kept) and this file.

**Safety design.** The labs are not shipped, collected or run by anything. `deploy/sync.yml` has no entry that ships `docs/` and none whose destination is `lab`, the Volume folder the notebooks use, so a sync never copies the labs or prunes their files. Every SQL file writes only inside the scratch schema `pipeline_mlb_dev.zz_lab`; `J9_cleanup.sql` drops it. The notebooks only read real tables. `tests/test_labs.py` enforces all of this, and also checks the question set (reference SQL must not use `MEASURE()`, must name real gold tables, must have the promised columns; the invented-term question must exist; a core question must not be in the exam set) and that notebooks and documents agree.

**Checks.**
| Check | Result |
|---|---|
| `pytest -m "not spark"` | 198 passed, 1 skipped (streamlit is not installed in the sandbox); that is Update 20's count plus 29 (16 lab tests, 13 secret-scan tests) |
| `tests/test_labs_spark.py` | 1 passed (all 23 reference SQL groups run against empty tables built from the real gold contracts and return the promised columns) |
| Break-it-on-purpose | The secret scan: each of its 9 pattern kinds has a planted-secret test, and three patterns were switched off one at a time (each made tests fail). The labs: 14 damaged copies are each reported. 6 guard conditions were also disabled one at a time in the test file (the zz_lab write check, the MEASURE check, the sync check, the token check, the duplicate id check and the duplicate question check) and each made at least one test fail. The first version of the SQL guard was wrong (it checked the verb, not the target); the test caught it |
| `contract_tool.py lint`, `catalog_tool.py lint` | 54 contracts 0 errors 3 warnings (the Lahman freshness SLAs); catalog 0 errors 0 warnings |
| `sync_to_volume.py --dry-run` | no STOPPED; nothing from `docs/labs` listed |

**Sandbox findings (Linux, DQX 0.17.2, datacontract-cli 1.2.12, pyspark 3.5.1, a mocked workspace client; NOT run in Databricks).**
* All 54 contracts pass the official `datacontract lint` as valid ODCS v3.1.0. This closes the open item "ODCS structure not validated with an official tool", at sandbox level.
* DQX generates rules from 46 of the 51 non-Lahman contracts; the 5 semantic contracts fail with `InvalidPhysicalTypeError` (no `physicalType`). Generated: 46 `has_valid_schema`, 368 `is_not_null`, 19 `sql_query` (our `rowCount` library metric). No explicit rules, no `is_unique`. Our 150 `fbl-dq-engine` rules and 23 `fbl-semantic-checks` rules are ignored.
* **`required: true` means two things.** In source contracts it means "present in the file"; DQX reads it as "not null". 113 source columns carry it, 11 have a silver twin with `required: false`; DQX flags 39 of 42 bronze player rows on `nickname`. This is a real contract-convention question, listed in `DQX_LAB.md` section 7; nothing was changed.
* DQX versus our quarantine on seed-7 bronze: team 6 versus 8 (overlap 5), player 39 versus 13 (overlap 13), batting 0 versus 31.
* A real local run of the pipeline on the seed-7 fixture reproduces the golden numbers (2,319 ledger rows, 26,846.06, 3,112.75, closed 620 and 619). The 23 reference SQL groups were run against it; results are in the `seed7_result` column and in `GENIE_AGENTS_LAB.md`.
* A trap found while writing the set: conversion for "journeys that saw a price drop" is 100 percent by construction (the dimension is always `no` for non-buyers).

**Verified in your workspace (pasted by you):** D0, D1, D2 and D3.
* D0: `pip install 'databricks-labs-dqx[datacontract]'` works on serverless through a package proxy and imports cleanly: DQX 0.17.2, datacontract-cli 1.2.12, databricks-sdk 0.122.0, pyspark 4.3.0.dev0+databricks.connect.19.1 (Spark Connect; the sandbox used pyspark 3.5.1 and sdk 0.175.0).
* D1: in the split, a warning-only row stays in the good frame AND appears in the bad frame (bad = any error or warning); the sandbox agrees. The first version of the D1 answers said the good frame held only the clean row, which was wrong: I had read only the bad frame, and your run caught it.
* D2: the team contract is valid against ODCS v3.1.0 and 51 of 51 non-Lahman contracts pass the official linter.
* D3: identical to the sandbox: the team contract gives 8 rules (1 schema, 7 not-null); 46 of 51 contracts generate, 5 semantic contracts fail with `InvalidPhysicalTypeError`; totals 46 `has_valid_schema`, 368 `is_not_null`, 19 `sql_query`. DQX **skips our `fbl-dq-engine` rules with one WARNING each** (8 for the team contract). D3 now counts those warnings quietly (the all-contracts loop printed hundreds of lines and the notebook output was truncated); in the sandbox the count is 150, all ours.
* D4 no longer calls `.cache()`, which serverless is believed (from memory, unverified) not to support.

**Not verified (needs your workspace).** Everything on Databricks: whether `pip install` works on Free Edition, whether the Genie Agents Benchmarks tab and the evaluation API exist for you, whether an Agent accepts a metric view, every `MEASURE()` query in the notebooks, every notebook cell. The notebooks were written from the documentation and from sandbox runs of the same code, not run on serverless.

**Open items.** (1) Decide, after Track D, what to do about `required` in source contracts. (2) Whether semantic contracts should carry `physicalType`. (3) The labs' results sheets are empty until you run them. (4) `docs/labs/genie/Genie_benchmarks_primer.md` is a copy of the chat primer; if you edit the original, copy it again.

## Update 20: 2026-12-08. Handbook chapters 0 and 1
This zip is Update 19 plus the first two chapters of the new handbook in `docs/handbook/`. Apply it instead of 19. No code changed.

**Why.** The goal after the cleanup is to understand the pipeline deeply and teach it. Chapter 0 says how to read the handbook (status tags, DE and AE tracks, the shape of a task chapter). Chapter 1 is the whole system on one page, the Job order with its dependencies, what `run_pipeline.py` and `runner.py` do, and one row's journey (player P027, the 900 lb player) through bronze, silver, gold and the semantic layer, with a break-it lab, a "why here" section, a teach-in-10-minutes box and a five-question self-check.

**What changed.** 2 files added (`docs/handbook/00_how_to_use_this_handbook.md`, `docs/handbook/01_the_system_on_one_page.md`), 2 changed (`README.md`: the Learn line; this file), 0 removed. 226 real files after.

**Checks.** Every code claim in the chapters comes from a file opened while writing: `run_pipeline.py`, `lakehouse/runner.py`, `plan.py`, `stages/{bronze,silver,gold,semantic}.py`, `resources/tix_platform.job.yml`, the FBL player contracts, `transforms/gold/dim_player.sql`, `mv_fbl_roster.sql`. Sandbox: `pytest -m "not spark"` passes with the same count as Update 19; the planner printed 56 lines. Not run: the P027 journey itself (the SQL in section 1.5 is for you to run after a Job run, and the break-it lab in 1.6 is not run anywhere yet).

**Open items from the chapters.** The numeric type silver gives `weight_lb`; whether Genie One surfaces the P027 warning; the capstone comparison with Databricks-native features.

## Update 19 (Step 0): 2026-12-08. Cleanup: `dist/` and the whole notebook route removed, so the repo is the pipeline
This zip is Update 18 with the junk and the legacy notebook route taken out. Apply it instead of 18. No pipeline logic changed. Everything removed is in `Databricks_19_removed.zip` (same folder layout).

**Why.** The repo is now a learning object. What is left should be what the `tix-platform` Job runs and what supports it. The older notebook route (single notebooks, Lahman SQL, the lab handbook) is not on that path and kept confusing the picture.

**Inventory (what each part is).** CORE = the Job needs it. SUPPORT = needed to build, test or operate. OPTIONAL = useful, not on the Job's path. HELD = kept for now, a decision is pending.
| Part | Class |
|---|---|
| `run_pipeline.py`, `run_tool.py`, `lakehouse/`, `transforms/`, `policy/`, `contracts/`, `catalog/` (data), `sql/fbl/metric_views`, `sql/tix/metric_views`, `deploy/sync.yml`, `resources/tix_platform.job.yml` | CORE |
| `src/lib/*` (9 modules: contracts, contract_checks, dq_engine, policy, publish_guard, comments, test_log, integrity, golden) | CORE |
| `tools/`: sync_to_volume, build_runner_kit (builds the zip), run_tests, generate_tix_data, check_tix_data, stage_landing, catalog_tool, governance_sql, train_models, verify_run, ontology_readiness | CORE |
| `tools/`: contract_tool, build_tix_contracts, tix_spec_ledger, tix_gold_descriptions, probe_workspace; `tests/`; `pytest.ini`; `requirements-dev.txt`; `databricks.yml`; `README.md`; `data/fbl/*.csv` (uploaded by hand to landing); the live docs | SUPPORT |
| `tools/`: drip_landing, identity_reference, make_fbl_data; `docs/DQ_ANSWER_KEY.md` | OPTIONAL |
| Lahman contracts (3) and `sql/metric_views/` (3); `app/`; `deploy/*.job.yml` one-off Jobs; `sql/01_setup_catalog.sql` | HELD |
| `dist/`, `contracts_bundle.json`, `data/RUNBOOK.md`, `docs/readme.md` (empty), `docs/PROJECT_CONTEXT.md` (stale), `docs/CONTRACTS_CHANGELOG.md` | JUNK or stale |
| The notebook route: `src/notebooks/`, `src/lib/fbl_pipeline.py`, `src/lib/sql_runner.py`, `tools/build_fbl_notebook.py`, `tools/render_sql.py`, `resources/fbl_dq_pipeline.job.yml`, `resources/mlb_pipeline.job.yml`, `sql/{setup,silver,gold,dq,manual,governance}`, `data/glossary`, `data/dq`, root `notebooks/` | LEGACY |
| The lab route: `docs/script_runner_handbook_md/`, `Script_Runner_Lab_Handbook.pdf`, `EXERCISES`, `MANUAL_MODE`, `PYSPARK_STARTER`, `DQ_PIPELINE`, `contracts_reference/` | LEGACY |

**What changed.** 0 files added, 10 changed, 177 removed. Real files: 401 before, 224 after.
- Changed: `README.md` (layout block, a new "first-time setup that is NOT automated" section, the Learn section), `databricks.yml` (comment), `docs/DATA_CONTRACTS.md` (the "consumes" and "manual movement" sections now describe the real flow: sync, then the `pipeline` task loads the YAML and the `contracts` step publishes it), `docs/PROJECT_CHANGES.md`, `src/lib/contracts.py` (bundle loader removed, so a stale `contracts_bundle.json` can no longer override the YAML), `src/lib/dq_engine.py` (`parse_rules_csv` removed), `src/lib/integrity.py` (`NOTEBOOK_ROUTE_ONLY` removed), `tools/build_runner_kit.py` (now only builds `lakehouse.zip`; the manual upload kit is gone), `tools/contract_tool.py` (`bundle`, `export-rules` and `compare` removed), `tools/governance_sql.py` (docstring).
- No test was removed: no test guarded anything that went. Tests that used `fbl_pipeline.py` or the notebook route did not exist.

**Checks (sandbox, Linux; pyspark 3.5.1 and Java 21 were installed here, so the Spark tests ran too).**
| Check | Result |
|---|---|
| `pytest -m "not spark"` | 169 passed, 8 skipped (the 8 are the Spark files) |
| Spark tests, run in groups: `test_fbl_pipeline`, `test_policy_spark`, `test_runner_policy`, `test_check_families`, `test_verify_run`, `test_tier_b_spark`, `test_bypass_attempts`, `test_tix_pipeline` | all passed; one documented `xfail` (`test_publish_is_all_or_nothing`, accepted risk in RUNBOOK 5c) |
| `contract_tool.py lint` | 54 contracts, 0 errors, 3 warnings (the Lahman freshness SLAs, as before) |
| `catalog_tool.py lint` | 0 errors, 0 warnings |
| `sync_to_volume.py --dry-run` | no STOPPED |
| `run_pipeline.py --catalog t --data-root /tmp/x --plan-only true --product fbl,tix --pipeline-root .` | 56 numbered lines |

**What to expect in your workspace (designed, not proven).** `deploy/sync.yml` prunes `src/`, `sql/` and `data/`, so the next sync removes the legacy files from the Volume too. `databricks.yml` now includes only `tix_platform.job.yml`, so a bundle deploy no longer creates the two old Jobs. The live Job's tasks are unchanged. Run the Job once after syncing and expect the same results as before.

**To apply.** Extracting a zip deletes nothing, so delete the removed paths yourself (from the folder that holds `pipeline\`):
```powershell
cd C:\Users\harmonx\Databricks\Databricks
Remove-Item -Recurse -Force notebooks, pipeline\dist, pipeline\contracts_reference, pipeline\src\notebooks, pipeline\sql\setup, pipeline\sql\silver, pipeline\sql\gold, pipeline\sql\dq, pipeline\sql\manual, pipeline\sql\governance, pipeline\data\glossary, pipeline\data\dq, pipeline\docs\script_runner_handbook_md -ErrorAction SilentlyContinue
Remove-Item -Force pipeline\contracts_bundle.json, pipeline\data\RUNBOOK.md, pipeline\src\lib\fbl_pipeline.py, pipeline\src\lib\sql_runner.py, pipeline\tools\build_fbl_notebook.py, pipeline\tools\render_sql.py, pipeline\resources\fbl_dq_pipeline.job.yml, pipeline\resources\mlb_pipeline.job.yml, pipeline\docs\readme.md, pipeline\docs\PROJECT_CONTEXT.md, pipeline\docs\CONTRACTS_CHANGELOG.md, pipeline\docs\DQ_PIPELINE.md, pipeline\docs\EXERCISES.md, pipeline\docs\MANUAL_MODE.md, pipeline\docs\PYSPARK_STARTER.md, pipeline\docs\Script_Runner_Lab_Handbook.pdf -ErrorAction SilentlyContinue
cd pipeline; py -m pytest -m "not spark"; py tools\sync_to_volume.py --dry-run
```
Then `git status` and commit. `dist/` was never tracked (it is in `.gitignore`).
**To restore anything:** extract `Databricks_19_removed.zip`; the files are in the same layout. Git history also has them.

**Held, to decide later.** The Lahman contracts and views (counts and golden numbers are pinned around them), `app/`, the `deploy/` one-off Jobs (the incremental ones await your run), and `sql/01_setup_catalog.sql` (the only place that creates the catalog and the `landing` Volume; partly outdated). `docs/WORKSPACE_TEST_PLAN.md` still names `src/notebooks/` as history. The FBL landing files are uploaded by hand from `data/fbl/`.

**Verified where.** Sandbox only. Nothing here was run in your workspace.

## Update 18: 2026-12-08. The gold publish now keeps column comments (staging-comments fix), Phase 10 check, RUNBOOK chapter 13
This zip contains everything up to Update 17a. Apply it instead of 17 or 17a.

### The problem, as found in your workspace
Every gold publish wiped the column comments, and they came back only when the `governance` task ran afterwards (version 61 of `gold.tix_dim_event` is the publish, version 62 the next comment commit, 3.5 minutes later; after three publishes at versions 32 to 34 nothing restored them for about 35 minutes). Cause: the publish is `overwrite` + `overwriteSchema`, which Delta records as `CREATE OR REPLACE TABLE AS SELECT`; a replace takes its column definitions from the incoming data, and the staging tables carry none (an empty `comment` column in `DESCRIBE TABLE gold_stage.tix_dim_event`). The lab experiment (step 2) showed that comments survive only when the incoming DataFrame carries them. The three explanations I had offered (identical schema, a different commit operation, comments on the staging table) were all disproved by your output. Data, audits, tags and table comments were never affected.

### What changed
| File | Change |
|---|---|
| `src/lib/comments.py` (new) | `publish_with_comments()`: attaches the contract's column comments to the DataFrame being published (a column comment is the `comment` key in that column's metadata), writes with the SAME overwrite + overwriteSchema call, reads the published table back, repairs any comment that did not arrive with `COMMENT ON COLUMN`, and returns what happened. Placeholder descriptions are skipped exactly as `governance` skips them; line breaks become spaces exactly as `governance` writes them |
| `lakehouse/stages/gold.py` | `publish()` calls it and logs one line per table, for example `published gold.tix_dim_event: 48 rows; column comments carried through the replace 12/12`. A repair shows as `REPAIRED n with COMMENT ON COLUMN`, a failure as `FAILED n`. A comment that cannot be written never fails a publish |
| `tools/governance_sql.py` | Imports the shared text helpers (same behaviour); docstring corrected. Still writes table comments and stays the safety net |
| `tests/test_column_comments.py` (new, 11) | The logic against fakes in which a replace keeps only the comments in the incoming frame: carried, bug reproduced without the fix, repair when the carry does not take, a failing comment reported not raised, same write options, placeholders, dropped columns, shared helpers, and that the contracts would carry exactly the 150 column comments `governance` applied to gold in your workspace |
| `tests/test_incremental_jobs.py` | +2: every SQL block in the docs may only name columns that `gold_publish_log`, `incremental_test_log` and `pipeline_step_log` really have (Update 17 shipped a lab query with a column that does not exist), and Phase 10, the RUNBOOK chapter and the corrected claims exist |
| `docs/WORKSPACE_TEST_PLAN.md` | New Phase 10: a control run before the fix, the same run after, one SQL query, the history, the 14 log lines and what each outcome means. The B3 and D rows, which said the real publish keeps comments, are corrected |
| `docs/DELTA_AND_LINEAGE_LAB.md` | Steps 1 and 2 now hold your results (H1, H2, H3 dead); the step 1 query is fixed (`row_count`); step 5 prints comments before and after a MERGE |
| `docs/RUNBOOK.md` | New chapter 13: the whole Update 17 and 18 checklist in order, and section 13.5 on this problem; two stale "comments survive" statements corrected; open-items line |

Files: **2 added, 8 changed, 0 removed** (compared with `Databricks_17a.zip`; the changed files include this log).

### What to expect
- `py -m pytest -m "not spark"`: **169 passed, 8 skipped** here.
- Normal Job: the `pipeline` task's gold publish step prints one new line per table. The publish reads each table back, so it may take a little longer. `governance` still runs and still applies 164 or 183 statements.
- A `REPAIRED` line is not a failure: it means real Delta did not keep the metadata and the safety net wrote the comment, which is still better than before, but it is the signal that the approach has to change (write the comments on the staging table).

### Verified where
Sandbox only: 13 new tests; mutations that were caught: the carry removed, the repair loop removed, the read-back removed, text not cleaned, the publish reverted to the old write, a failed repair raising, and a wrong column name in a doc query. I also built the zip and ran the new test files from a Volume-like layout (no `lakehouse/` folder), which is the situation that broke Update 17. **Not proven:** that real Delta keeps comments attached this way. That is exactly what Phase 10 checks.

### Not changed, on purpose
`governance` still re-applies unchanged comments (about 13 history commits per table per run). Skipping comments that already match is a possible later change.

---

## Update 17: 2026-12-08. Incremental-load harness (drip tool, four one-off Jobs), Delta and lineage lab, Phase 9 of the test plan
This zip contains Updates 2 to 16 as well. Apply it **instead of** Update 16 (it contains it). Update 16's own steps (Phase 8, N1 to N6) are still yours to run.

### Fix 17a (same day, after your first Job run)
`lakehouse_tests` (Tier B, run from the synced Volume) failed at collection: `tests/test_drip_landing.py` imported `drip_landing`, but conftest puts `tools/` on `sys.path` only for a repo checkout, and the Volume has no `lakehouse/` folder. The sandbox could not see this because it always ran from a checkout. The file now skips itself unless `lakehouse/` exists (the same marker conftest uses), and I checked collection from a copy laid out like the Volume (no `lakehouse/`, no `deploy/`): both new test files skip cleanly. Only `tests/test_drip_landing.py` and this log changed. Your local run was unaffected (156 passed, 8 skipped).

### Why
Two things you asked to learn: how Delta behaves on OUR tables (history, time travel, restore, constraints, MERGE, change data feed, lineage) and what the pipeline does when data keeps arriving. Today every run is a full reload and the live Job delivers all batches at once, so the second question could not be asked. This update adds the delivery side and the measuring side. It deliberately runs nothing in your workspace.

### What changed
| Area | Change |
|---|---|
| `tools/stage_landing.py` | The copy moved into `deliver_batches()` (shared with the drip). Each file is written as `.<name>.tmp`, then renamed to its final name, so a run starting mid-copy never reads a half file (Spark ignores names starting with `.` or `_`). If the rename is refused the file is copied directly and the result says so. `stage` behaves as before; new flag `--no-atomic` for the old behaviour |
| `tools/drip_landing.py` (new), `run_tool.py`, `tools/build_runner_kit.py` | Tool `drip`: for K in `--first`..`--last` wait `--wait-minutes`, deliver batch K with the same copy logic, write a receipt file under `<dst>/_receipts/` (a NEW file per delivery, so a trigger can watch it even though the snapshot files are replaced in place), append a row to `governance.incremental_test_log` (test id, batch, planned wait, `delivered_at` from the Spark clock, copy seconds, files, replaced, bytes, method). `--init` only creates the receipts folder (`stage --reset` deletes it). Fails before the first wait if a batch is missing. Registered in `run_tool.py`, shipped in `lakehouse.zip` |
| `tools/probe_workspace.py` | New lines: `delta_describe_history_and_detail`, `delta_timestamp_as_of_and_deep_clone`, `delta_change_data_feed`, `delta_check_and_not_null_constraints`, `volume_file_rename_and_hidden_names` (tests the drip's atomic-copy assumption on a real Volume), `overwrite_publish_history_info` (for the comment mystery), `system.access.column_lineage`; MANUAL lines for the file arrival trigger, replaced files and subfolders, the shortest schedule, the failure e-mail and the Lineage tab |
| `deploy/incremental_drip.job.yml`, `incremental_pipeline_arrival.job.yml`, `incremental_pipeline_schedule.job.yml`, `incremental_pipeline_full.job.yml` (new) | One-off Jobs, pasted by hand and deleted afterwards (not in `resources/`). Drip: `generate` (default seed 7, 6 batches, into `landing/incr_generated`), `check`, `prepare` (`stage --through 0 --reset` into the REAL `landing/tix`), `init_receipts`, `drip`. Lean pipeline Jobs: the real `pipeline` and `verify` tasks, one with a file arrival trigger on `landing/tix/_receipts/`, one with a 3-minute schedule, both created PAUSED, `max_concurrent_runs` 1, queue on, failure e-mail. Full Job: the lean tasks plus the live `tag`, `governance`, `certify`, `readiness`, no trigger |
| `docs/DELTA_AND_LINEAGE_LAB.md` (new) | Ten hands-on steps on scratch schema `zz_lab` (gold only read): history of a real publish, two hypotheses for why the probe loses a column comment and the real publish does not (H1 same versus changed schema, H2 different commit operation) with an experiment that separates them, `DEEP CLONE`, time travel, `RESTORE` (and why it is per table, not a rollback of a 14-table publish), constraints versus our rule actions, `MERGE`, change data feed, `mergeSchema` versus `overwriteSchema`, `OPTIMIZE`, `VACUUM ... DRY RUN` (never `RETAIN 0`), lineage UI and system tables against our declared `dependsOn`. All Result cells are empty |
| `docs/INCREMENTAL_TEST.md` (new) | The questions, what the sandbox proved, the analysis of Auto Loader, silver MERGE, incremental gold and "keep scheduled full reloads" with a decision rule, citing the Databricks pages I read today. Section 3 ("What we measured") is empty until you paste results |
| `docs/WORKSPACE_TEST_PLAN.md` | New Phase 9: probes T1 to T9 with what the documentation says each should show, the exact run order for variants A, B and the full run, what could exhaust a quota, expected landed row counts per batch (checked against the generator by a test), report queries R1 to R5, results-sheet rows |
| Tests | `tests/test_drip_landing.py` (16) and `tests/test_incremental_jobs.py` (12): drip versus `stage --through 6` byte for byte, log rows, receipts, atomic copy and its fallback, the four Job files against the live Job, triggers paused, doc claims (row counts, probe names, no `RETAIN 0`, no write to gold) |

Files: **10 added, 6 changed, 0 removed** (the six include this log; `dist/runner_kit` is a build artifact and is not regenerated here).

### What the documentation says that shaped the design (read 2026-12-08)
A file arrival trigger checks subdirectories recursively and about once a minute; **overwriting a same-name file does not trigger a run**; its cooldown counts from when the previous run completes. So the receipt file is needed (the snapshot CSVs are replaced in place), and an arrival trigger should rarely overlap runs, while a schedule can. Probes T2 and T3 check both on Free Edition.

### What to expect
- `py -m pytest -m "not spark"`: **156 passed, 8 skipped** here (baseline 128 plus 28 new).
- Nothing in the live `tix-platform` Job changed. `stage` now writes through temporary names; with a normal Volume the end state is identical.
- Designed, not proven: the rename on a Volume (probe T7), every trigger and schedule behaviour, queueing, quota use, the new probe lines, timing. The probe code is syntax-checked only: pyspark is not installed in the sandbox.
- Whoever runs Phase 9 step 1 to 3 overwrites the real landing folder and tables with seed-7 data; run `tix-platform` once afterwards.

### Verified where
Sandbox only: 28 new tests, each broken on purpose. Mutations that were caught: copy straight to the final name; receipt written before the data; log insert removed; wait removed; receipt placed inside an entity folder; off-by-one batch range; cumulative delivery instead of one batch; an extra generator option; an unpaused trigger; a drifted pipeline argument; the trigger watching another folder; parallel runs allowed; a wrong tool name; a wrong row count in the plan; a probe name that does not exist; `RETAIN 0` in the lab. Workspace: nothing yet.

---

## Update 16: 2026-12-08. A stricter certification gate, a `readiness` task and failure e-mail in the Job, and a one-off red-gate test
This zip contains Updates 2 to 15 as well. Apply it instead of Update 15.

### Why
Four loose ends from the workspace sessions: (1) `certify` and the closed-gate failure were only proven in the sandbox, and the live Job may not have the task; (2) nobody is told when the Job fails; (3) drift (metric views losing tags) is only seen if someone runs `readiness` by hand; (4) the certification gate checked that a run had passing verification rows, not that it was the run that last published gold (your own publish log showed such a case).

### What changed
| Area | Change |
|---|---|
| `tools/governance_sql.py` | `certification_gate` takes the gold table list and also requires that the run is the LATEST publisher of every gold table in `governance.gold_publish_log`. Closed (with a reason naming the tables) when a table was re-published by another run, was never logged, or the log is unreadable or empty. Only the latest row per table counts. `main` passes the 14 gold tables. Calling the gate without a list still skips this check, so older callers work |
| `resources/tix_platform.job.yml` | New last task `readiness` (`readiness --live`, depends on `certify`, `run_if: ALL_DONE`, so it also runs when an earlier task failed; it only reads and always exits 0). `email_notifications.on_failure` at Job level (your address, already in the file's workspace paths). Header comments explain both |
| `tests/test_governance_sql.py` | 3 new tests: the gate against a fake publish log (latest wins, old publications ignored, never logged, unreadable, empty, text comparison of run ids); `main` fails the task with `CERTIFICATION NOT APPLIED` when a later run published; the red-gate Job file. `FakeSpark` now serves the verification table and the publish log separately |
| `tests/test_ontology_readiness.py` | 3 new tests: the Job's `readiness` task (after `certify`, `ALL_DONE`, `--live`, catalog, no `--strict`, nothing waits on it); its arguments parse and the report returns 0; the Job has an `on_failure` address |
| `deploy/red_gate_test.job.yml` (new) | One-off Job `tix-platform-red-gate-test`: `certify_red` (governance `--certify --apply` with a `test_run_id` parameter that defaults to an id that cannot exist) and `readiness_after_red` (`ALL_DONE`). Kept out of `resources/` like `workspace_test.job.yml` |
| `docs/WORKSPACE_TEST_PLAN.md` | New Phase 8 (tests N1 to N6): the exact blocks to paste into the live Job, the red-gate procedure, the SQL to find the run ids, the expected messages, and rows in the results sheet |

Files: **1 added, 6 changed, 0 removed** (the six include this log). Not changed: the pipeline, contracts, `tag`, `verify`, the catalog, the other tools.

### The trade-off of the tighter gate
A manual `governance --certify` with an older run id is now refused: its verification no longer describes what is in gold. Inside one `tix-platform` run the gate should open, because `certify` runs in the same run that published. It closes when another run (the workspace-test Job, a manual re-run) published gold in between. Because `queue.enabled` is on and Databricks defaults to one concurrent run, two `tix-platform` runs should not overlap (not verified: I did not set `max_concurrent_runs`).

### What to expect after applying
- `py -m pytest -m "not spark"`: **128 passed** in the sandbox (122 before; 8 skipped there for lack of pyspark).
- In the Job: `certify` prints `... is the latest publisher of all 14 gold tables`; `readiness` prints its `READINESS ok= gap= unknown=` report; a failed run sends an e-mail (only if Free Edition supports it).

### Verified, and where
- Sandbox: the new gate tests pass; six deliberate breaks of the gate (ignore the other publisher, oldest instead of latest, never-logged ignored, `main` drops the table list, unreadable log opens, run ids compared as non-text) are each caught by a failing test; six breaks of the Job YAML (no `run_if`, wrong dependency, no `--live`, `--strict` added, no e-mail block, wrong catalog) and three of the red-gate file (default id a real one, `ALL_SUCCESS`, no `--apply`) are each caught.
- Documentation read: the run-if page lists the six conditions (all succeeded, at least one succeeded, none failed, all done, at least one failed, all failed); the notifications page says job-level notifications are not sent for failed tasks that are retried (no task here retries) and does not mention Free Edition. The Free Edition limits page lists a limit of 5 concurrent job tasks per account and does not mention notifications or schedules. The YAML names `email_notifications`, `on_failure` and `run_if: ALL_DONE` come from the Jobs API and bundle schema as I know them and from the repo's own earlier commented `email_notifications` block, NOT from the pages I read (they show only the UI).
- NOT verified in your workspace (Phase 8 checks them): that Free Edition accepts and sends the e-mail; that `run_if: ALL_DONE` runs `readiness` after a red `certify`; that the new gate opens in a normal run and refuses an older run id against the real `gold_publish_log`.

## Update 15: 2026-12-08. The six orphan gold tables are assigned to data products
This zip contains Updates 2 to 14 as well. Apply it instead of Update 14.

### Why
The first live readiness run found six gold tables that belong to no data product, so no code ever gave them a `data_product` tag or a domain. You approved the assignment I proposed: the four customer, identity and event tables go to `tix-customer-engagement`, and the two model feature tables go to a new ML product.

### What changed
| Area | Change |
|---|---|
| `catalog/products/tix-customer-engagement.yml` | Version 0.1.0 to 0.2.0. Two new artifacts: `customer_identity` (`tix.gold.dim_customer`, `tix.gold.customer_person`, `tix.gold.fact_session_identity`) and `events_reference` (`tix.gold.dim_event`) |
| `catalog/products/tix-ml-features.yml` (new) | Product `tix-ml-features` (draft 0.1.0, domain Customer, owner `data_science`). Artifacts `purchase_propensity_features` and `plan_risk_features`. The description says these are for training, not reporting, and that the data is generated |
| `tests/test_ontology_readiness.py` | The shipped-repo test now requires ZERO gaps and that "every gold table and metric view belongs to a data product" is OK (before, it tolerated that one gap) |
| `docs/WORKSPACE_TEST_PLAN.md` | New Phase 7 (tests M1 to M5) with the exact counts to expect; canary cleanup recorded |

Not changed: the pipeline, contracts, the Job, `tag`, `governance`, `certify`, the Pages and domains. The new product uses the existing Customer domain; the plan-risk table's own contract says domain `sales`, so if you would rather have it under Sales, say so and I will move it (a one-line change, but it needs its own product).

### What to expect after applying
- `py -m pytest -m "not spark"`: **122 passed** in the sandbox (8 skipped there for lack of pyspark). `py tools\catalog_tool.py lint`: 4 products, 0 errors, 0 warnings.
- After the `tag` task runs with this version: `applied 38 statements, 0 skipped` (19 objects x 2), `data_product` on 19 objects (was 13), Customer 10 objects (was 4), Baseball Operations 5, Sales 4.
- Readiness live: `data_product tag present: 19 of 19`, no GAP.
- `governance --certify` is unaffected: it certifies by contract layer, not by product, and already covered all 19.

### Verified, and where
- Sandbox: Tier A; with the new product file removed the readiness test fails.
- NOT verified in your workspace: the tag counts above (Phase 7 checks them).

## Update 14: 2026-12-08. A `certify` task that fails loudly, the `verify` fixture decided, three fbl descriptions rewritten, and the "publish the domain first" finding
This zip contains Updates 2 to 13 as well. Apply it instead of Update 13.

### Why
Your second workspace session showed that everything in the plan works, and left four items that were only on a list: (1) certification was manual, so after every full Job run the five metric views lose their tags and certification (they are re-created each run); (2) a closed certification gate printed `CLOSED` and the task still ended green; (3) `verify` had an open item about `--fixture`; (4) three fbl dimension descriptions said how a value is guaranteed instead of what it means. The domain tests also showed that a Page in an unpublished domain does not reach Genie One.

### What changed
| Area | Change |
|---|---|
| `resources/tix_platform.job.yml` | New last task `certify`: depends on `tag`, `governance` and `verify`, runs `governance --certify --run-id {{job.run_id}} --apply`. Header rewritten: certification and the `verify` fixture decision are explained, the two open items are gone |
| `tools/governance_sql.py` | `main` exits **1** when `--certify --apply` was requested and the gate is CLOSED. It prints `CERTIFICATION NOT APPLIED` and `FAILING ON PURPOSE`, and still writes the comments first (they do not depend on the gate). A dry run with a closed gate exits 0 and says apply would fail. `main` takes an optional `spark` so it can be tested |
| `tests/test_governance_sql.py` | 6 new tests: closed gate with `--apply` fails but still applies comments; closed gate without a run id fails; dry run exits 0; open gate certifies 19 and exits 0; no `--certify` is unaffected; the Job has the `certify` task wired as above |
| `tests/test_verify_fixture_matches_generate.py` (new) | Reads the Job and the generator's defaults: `verify` may use `--fixture` only if `generate` is the golden input (seed 7, everything else default), and must use it if it is. The Job's `generate` is not (strong signal, more orders, other intervals), so `verify` correctly has no `--fixture`. 5 tests |
| `contracts/gold/fbl_gold_dim_team.yaml`, `fbl_gold_dim_player.yaml` | Descriptions of `mascot`, `full_name` and `nickname` now say what the value means (and that `None` means not recorded). Version 1.0.0 to 1.0.1 for both (a changed contract with an unchanged version is a policy error in `contract_tool.py diff`) |
| `catalog/products/fbl-league-stats.yml` | The product points at `dim_player` and `dim_team` 1.0.1 (the catalog lint checks this) |
| `tools/catalog_tool.py`, `tests/test_bulk_export.py`, `docs/import/` (regenerated) | The domain sheet and the README now say: publish every domain before importing its Pages (observed: an unpublished domain's Page was not used by Genie One). 1 new test |
| `docs/WORKSPACE_TEST_PLAN.md` | "Where we are" rewritten from your results; the results sheet is filled in; B3 versus D is resolved from the publish log; the K2 and K3 canary results are marked inconclusive with the three things to check first |
| `docs/RUNBOOK.md`, `docs/CONTRACTS_CHANGELOG.md` | The `certify` task and the `verify` decision are documented; the changelog records the description change and version bumps |

Not changed: the pipeline, the stages, `tag`, `readiness`, the probe, `contracts_bundle.json` and `src/notebooks/fbl_dq_pipeline.py` (both were already out of date relative to the contracts before this update and the live Job does not use them).

### What to expect after applying
- `py -m pytest -m "not spark"`: **122 passed** in the sandbox (8 skipped there for lack of pyspark; on your machine fewer skip).
- Update the live `tix-platform` Job to add the `certify` task (copy the last task from `resources/tix_platform.job.yml`, or bundle bind). Until then nothing changes in Databricks.
- The next full Job run: `certify` runs last and prints `certification gate: open: 8 verification checks passed for run <this run's id>` and `applied 183 statements, 0 skipped`. If `verify` failed, `certify` is skipped (its dependency failed). If the gate is closed for any other reason, the task is red.
- `governance` writes the three new descriptions on that run (the gold comments change for `mascot`, `full_name`, `nickname`).
- Because the contracts changed, the code version stamp changes: `lakehouse_tests` must pass in the same Job run for `verify`'s `code_was_tested` check to pass (it does by order).

### Verified, and where
- Sandbox: Tier A. I broke each change on purpose: with `return 1` replaced by `return 0` the two closed-gate tests fail; with `certify` depending on `pipeline` instead of `verify` the Job test fails; with `--fixture seed7` added to `verify` the fixture test fails.
- NOT verified in your workspace: the `certify` task in a real Job run, and that a closed gate shows red in the Jobs UI.
- Not changed, and a known gap: the gate checks that the run has passing verification rows, not that this run was the last one to publish gold. Your publish log showed gold re-published by later test runs than the one you certified. Here the data was identical so nothing was certified wrongly, but the gate would not have noticed.

## Update 13: 2026-12-07. Bulk-import files carry real Unity Catalog names; the test plan now has ontology canary tests
This zip contains Updates 2 to 12 as well. Apply it instead of Update 12.

### Why
The first Genie Code bulk import (`baseball_operations`, from your workspace) showed three things. (1) The related assets in the term files were written as `fbl.gold.dim_team` and `tix.silver.event_participant`: the first part is a data PRODUCT, not a catalog, so Genie Code could not find them and mapped them to the real tables itself. (2) The Pages came out Published although the prompt said drafts. (3) The owner was not set and the source file could not be linked. Separately, a correct Genie One answer could not tell you whether the ontology did anything, because the real terms overlap with the column comments.

### What changed
| Area | Change |
|---|---|
| `tools/catalog_tool.py` | New `asset_ref` resolves a related asset to `<catalog>.<physicalName>` from its contract (`pipeline_mlb_dev.gold.fbl_dim_team`, view or table). `bulk_files` and `bulk_export` take the contracts and refuse to write a file when an asset cannot be resolved. New `--uc-catalog` option (default `pipeline_mlb_dev`) on `bulk-export` |
| Prompts in `docs/import/02_genie_code_prompts.md` | Ask Genie Code to link exactly the listed Unity Catalog names (skip and tell you if one does not exist), to leave the owner unset, to show the proposal and wait for your go-ahead, and not to publish. The "Create them as drafts" line is gone because it was ignored |
| `docs/import/` (regenerated) | All 7 term files use full names. README records what the first import verified (Markdown accepted, source file not linkable, owner not carried over, Pages came out Published) |
| `tests/test_bulk_export.py` | 3 new tests (9 in all): every related asset is `pipeline_mlb_dev.<schema>.<table>` and never starts with a product id; an unresolvable asset stops the export; the prompts contain the new instructions |
| `docs/WORKSPACE_TEST_PLAN.md` | New "Where we are" section with your results so far; Phase 4 reworked (domains first, per-domain checks, a note on the rate-limit error you hit); new Phase 6 with canary tests K1 to K7 (a throwaway Page, a throwaway column comment, a throwaway certified table, synonym, invented-term and propagation checks) and a table for reading them together; the results sheet is pre-filled |

Not changed: the catalog YAML, the Job files, the pipeline, contracts, `governance`, `tag`, `readiness`. Which product owns the six orphan tables is still your decision.

### What to expect after applying
- `py -m pytest -m "not spark"`: **110 passed, 1 skipped** on your machine (the sandbox shows 8 skipped for lack of pyspark).
- `py tools\catalog_tool.py lint`: 0 errors. `py tools\catalog_tool.py bulk-export` rewrites `docs/import/` to exactly what is in the zip.
- The three Pages already in your workspace were imported from the OLD files; nothing here changes them. Compare them with the new `pages/baseball_operations.md` (test G4).

### Verified, and where
- Sandbox: Tier A; with the old behaviour (contract id as the asset name) put back, the stale-files test and the new Unity Catalog name test both fail. The new names match the tables Genie Code chose in your workspace (`fbl_dim_team`, a `tix_event_participant` table, `mv_fbl_batting`).
- NOT verified: that Genie Code links exactly the names it is given, that it waits for a go-ahead and does not publish, and everything in Phase 6. Those are what the plan tests.
- The rate-limit message (`Failed to get domain due to rate limiting`) is recorded as a finding; the cause is not known.

## Update 12: 2026-12-07. Readiness no longer blames the tag task for tables that are in no data product
This zip contains Updates 2 to 11 as well. Apply it instead of Update 11.

### Why
The first live readiness run reported `data_product tag present: 13 of 19`, with the advice "run the tag task". The tag task had worked (26 applied, 0 skipped). The 6 missing tables (`tix_customer_person`, `tix_dim_customer`, `tix_dim_event`, `tix_fact_session_identity`, `tix_feature_plan_risk`, `tix_feature_purchase_propensity`) are in none of the three products in `catalog/products/`, so no code ever tags them and none of them reaches a domain. The check expected tags on everything and pointed at the wrong fix.

### What changed
| Area | Change |
|---|---|
| `tools/ontology_readiness.py` | The live tag check expects the tag only on product outputs. A new static check, "every gold table and metric view belongs to a data product", names the tables that are in no product (a GAP: it is a catalog decision, not a run problem). When metric views are the untagged ones, the hint now says they are re-created on every run and `tag` must follow every pipeline run |
| `tests/test_ontology_readiness.py` | 3 new tests (16 in all); the shipped-repo test now allows exactly the one GAP above |
| `docs/WORKSPACE_TEST_PLAN.md` | Test D now includes a `gold_publish_log` query that proves the re-run really re-published gold; Phase 2 says to type the run id into the parameter box |

Not changed: the catalog. Which product should own the six tables is a decision (see the reply that came with this zip). Until then the readiness report shows that one GAP, by design.

### What to expect after applying
- `py -m pytest -m "not spark"`: **107 passed, 1 skipped**.
- Readiness: `ok=10 gap=1`; the one GAP is the six tables. After they are assigned to products: gap=0.

### Verified, and where
- Sandbox: Tier A; with the old expectation put back, the new live test fails.
- From your workspace (first live run, recorded in `claude/workspace-test-results.md` in the project): tags 26 applied; 13 of 19 tagged; after a re-run 8 of 19 (the 5 metric views lost theirs).

## Update 11: 2026-12-07. Fix the tag SQL that Databricks rejected in the first real Job run
This zip contains Updates 2 to 10 as well. Apply it instead of Update 10.

### Why
Test A4 of the workspace plan (the first real run of the `tag` task): `Applied 0 statements, 13 skipped`, every one with `PARSE_SYNTAX_ERROR at or near '='` on `ALTER ... SET TAGS ('<domain>', 'data_product' = '...', ...)`. The statement mixed a key-only entry (the domain tag) with key = value pairs, which Databricks does not accept in `SET TAGS`. So NO tag was ever applied, which would also have left every domain empty (test F5) and the `data_product` readiness check red. This is a bug that predates Update 9; sandbox tests only compared the SQL text, never the grammar.

### What changed
| Area | Change |
|---|---|
| `tools/catalog_tool.py` `tags_sql` | Two statements per table or view: `ALTER ... SET TAGS ('data_product' = '..', 'product_artifact' = '..')` (key = value only) and ``SET TAG ON TABLE|VIEW <name> `<domain tag key>` `` (key-only, the documented form that makes a value optional). Same statement form that `governance --certify` already uses |
| `tools/probe_workspace.py` | Three new probe lines, so the next run proves the forms BEFORE the tag task: `alter_set_tags_key_value`, `set_tag_key_only`, and `tag_mixed_key_only_form_info` (reproduces the rejected form; informational) |
| Tests | `tests/test_governance_sql.py`: a new test that no `SET TAGS` entry is key-only, plus extra assertions for the `SET TAG ON` lines |
| `docs/WORKSPACE_TEST_PLAN.md` | New test B6 |

Not changed: the Job files, `governance`, the pipeline, contracts, the bulk-import files.

### What to expect after applying
- `py -m pytest -m "not spark"`: **104 passed, 1 skipped**.
- Re-run the `tag` task: expect `applied 26 statements, 0 skipped` (13 tables/views x 2). Skips that remain name a real reason (a governed tag key that does not exist or lacks ASSIGN).
- The probe now prints three more lines.

### Verified, and where
- Sandbox: Tier A; with the old mixed form put back, the new test fails.
- NOT verified: that the two new forms are accepted. The Databricks documentation shows the key = value form for `SET TAGS` and shows `SET TAG ON ... tag_key [= tag_value]` with an optional value; the probe lines test both in your workspace.

## Update 10: 2026-12-04. Bulk-import files for domains and glossary terms, and one plan to test everything in Databricks
This zip contains Updates 2 to 9 as well. Apply it instead of Update 9.

### Why
Domains and glossary terms were only YAML plus an unverified REST script. Databricks has no file import for domains and imports Pages (glossary terms) through a Genie Code conversation in the UI, so the project needed the documents and the exact prompts that flow reads. And every open question about the workspace was scattered across Updates 8 and 9; you asked to test it all at once.

### What changed
| Area | Change |
|---|---|
| `tools/catalog_tool.py` | New `bulk-export` command (`bulk_files`, `bulk_export`): writes `docs/import/` from `catalog/`. Nothing else in the tool changed |
| `docs/import/` (NEW, generated) | `README.md`, `01_domains.md` (copy-ready fields for each of the 9 domains, parents first), `02_genie_code_prompts.md` (one prompt per domain), `pages/<domain>.md` (7 files, 23 terms: one `# Term` heading each, body word for word) |
| `deploy/workspace_test.job.yml` (NEW) | One-off Job `tix-platform-workspace-test`: probe, readiness static, readiness live before, a re-run of the pipeline step, readiness live after publish, certification dry run. No `--apply` anywhere. Deliberately not in `resources/` so `bundle deploy` does not pick it up |
| `docs/WORKSPACE_TEST_PLAN.md` (NEW) | Phases 0 to 5 with a test id, a pass and a fail for each, and a results sheet: pipeline, probe, readiness, certification, domains, glossary, Genie One |
| `docs/RUNBOOK.md` section 10 | Corrected: `publish` sends domains and pages only, not products; no single-domain option (use a reduced `--catalog-dir`); pointers to the new files |
| Tests | `tests/test_bulk_export.py` (6), `tests/test_workspace_test_plan.py` (5) |

Not changed: `publish`, the pipeline, contracts, metric views, the Job in `resources/`.

### What to expect after applying
- `py -m pytest -m "not spark"`: **103 passed, 1 skipped** (92 plus 11 new).
- `py tools\catalog_tool.py bulk-export` rewrites `docs/import/` and changes nothing if `catalog/` did not change; `tests/test_bulk_export.py` fails if the files are stale.
- Pipeline results do not change.

### Verified, and where
- Sandbox: the generator output against the YAML (no term dropped, every body word for word, one `#` heading per term, parents before subdomains, no stale files); the test Job parses, uses registered tools and resolves its dependencies; its `pipeline_rerun` task equals the real `pipeline` task. Break-it checks: a stray `# ` line in a page body, an edited synonym without regenerating, `--apply` added to the test Job and a renamed task each fail the matching test.
- NOT verified: that Databricks accepts Markdown as a bulk-import source, what Genie Code does to the text, whether Free Edition offers Domains, Pages or Ontology, and every step of the plan. The documentation says the domain must be named in the conversation and the Pages arrive as drafts; it does not state accepted file types or size limits.

## Update 9: 2026-12-04. One comment writer, a governance task in the Job, and a report-only Ontology readiness check
This zip contains Updates 2 to 8 as well. Apply it instead of Update 8.

### Why
`tag` (`catalog_tool.py tags-apply`) wrote a table comment ("<purpose> [data product: ...]") and `governance` wrote the contract's table comment. With both in the Job, whichever finished last decided what Unity Catalog showed, and for a metric view the tag task could also overwrite the comment that lives in the view's own YAML. The Job had no `governance` task at all. Nothing told you whether the metadata Genie Ontology learns from was complete.

### What changed
| Area | Change |
|---|---|
| `tools/catalog_tool.py` | `tags_sql` / `tags-apply` write TAGS only (domain tag, data_product, product_artifact). The COMMENT statement is removed; docstrings say who owns comments |
| `resources/tix_platform.job.yml` | New `governance` task (`--apply`, no `--certify`) after `tag`. Header notes two OPEN ITEMS: `verify` has no `--fixture`; no `certify` task yet |
| `tools/ontology_readiness.py` (NEW), `run_tool.py` | `run_tool.py readiness`: report only, always exit 0. Static checks of descriptions, metric views, catalog YAML, comment ownership and the Job; optional `--live` reads Unity Catalog information_schema |
| Tests | New `tests/test_ontology_readiness.py` (13). `tests/test_governance_sql.py`: the apostrophe test for the old comment text became "tags-apply emits no COMMENT" (two tests) plus a Job ordering test |
| Docs | RUNBOOK 10b: who writes what, the readiness report, and nine step-by-step workspace test steps |

Not changed: how `governance` writes comments, the gate, `verify`, the pipeline, contracts, metric view SQL. The "[data product: X]" suffix is no longer appended to comments; the same fact is in the `data_product` tag.

### What to expect after applying
- `py -m pytest -m "not spark"`: **92 passed, 1 skipped** (77 plus 15 new; the skip is streamlit). In a sandbox without pyspark 8 more are skipped.
- Readiness from the synced Volume (`run_tool.py readiness --pipeline-root <Volume>`): ok=9 gap=0 unknown=2 info=3; the two unknowns are the Job file (not on the Volume) and your workspace's Domains/Pages.
- `py tools\sync_to_volume.py --dry-run`: no STOPPED (the zip builder lists `ontology_readiness.py`; a guard test caught it missing once).
- After a Job run, table comments are exactly the contract wording, and the metric views keep the comment from their YAML.
- `tag` runs, then `governance`; the Job has one more task.
- Pipeline results and gold numbers do not change.

### Verified, and where
- Sandbox: Tier A; break-it checks (a COMMENT put back into `tags_sql`, and `governance` made to depend on `pipeline` instead of `tag`, both fail their tests; each readiness gap test damages a copy of the repo in one way and expects that GAP).
- NOT verified in your workspace: the new Job task, `tags-apply`, `governance --apply`, and the whole `--live` part of the readiness report (its information_schema column names follow the Unity Catalog docs and are untested). Steps are in RUNBOOK 10b.

## Update 8: 2026-12-04. Real column descriptions (tix gold, fbl semantic) and comments in every metric view
This zip contains Updates 2 to 7 as well. Apply it instead of Update 7, not after it.

### Why
`run_tool.py governance` writes column comments from the contracts and skips any description that only repeats the column name. On Update 7 that meant it would write **no column comment for any of the 114 tix gold columns** (114 skipped), and the tix metric views had display names and synonyms but no per-field comments. Genie and the catalog read those sentences, so a table without them is described only by its name. The descriptions below were written from what each transform actually computes (`transforms/gold/*.sql`), the silver contracts and the glossary Pages.

### What changed
| Area | Change |
|---|---|
| tix gold (114 columns, 11 tables) | New `tools/tix_gold_descriptions.py` holds every description. `tools/build_tix_contracts.py` reads it (a description written directly in a gold spec still wins). The 11 `contracts/tix/gold/*.yaml` files were regenerated: only property descriptions differ (checked structurally) |
| fbl | `contracts/gold/fbl_gold_fact_batting.yaml` (doubles, triples), `contracts/semantic/fbl_semantic_mv_fbl_batting.yaml` and `..._roster.yaml` (26 properties), `sql/fbl/metric_views/mv_fbl_batting.sql` and `mv_fbl_roster.sql` (31 new `comment:` lines) |
| tix metric views | `sql/tix/metric_views/mv_sales.sql`, `mv_installments.sql`, `mv_engagement.sql`: 35 new field and measure `comment:` lines, worded exactly like the semantic contract descriptions |
| Three tix semantic descriptions corrected | They said more or less than the SQL does: `saw_price_drop` (it looks between the first visit and the **purchase**, and is always "no" for a non-buyer, not "between the first visit and now"), `be_backs` (computed for non-buyers too: visits minus one), `mv_installments.sale_type` (always primary: the view covers primary orders only) |
| Tests | New `tests/test_descriptions.py` (5 Tier A tests). `tests/test_governance_sql.py`: the placeholder test no longer depends on how many placeholders the repo has (it now uses a stand-in contract set; it said itself to update it once all were written) |

No contract `version` changed: `diff_contracts` does not classify descriptions, and the product files pin versions, so a bump would only add noise. `exprHash` is a hash of each formula, not of comments or descriptions, so no `stamp` was needed. Not touched: the Job file, the pipeline code, gold transforms, silver and source contracts, Lahman contracts, `sql/governance/*.sql`.

### What to expect after applying
- `py -m pytest -m "not spark"`: **77 passed, 1 skipped** (72 plus the 5 new; the skip is streamlit).
- `py tools\contract_tool.py lint`: 54 contracts, 0 errors, 3 old Lahman warnings. `py tools\catalog_tool.py lint`: 0 errors, 0 warnings.
- `py tools\sync_to_volume.py --dry-run`: no STOPPED.
- Governance dry run (`run_tool.py governance ... --product fbl,tix`, no `--apply`): was fbl 3 table + 34 column comments, 2 skipped; tix 11 table + 0 column comments, **114 skipped**. Now fbl 3 + 36, tix 11 + **114**, 0 skipped.
- After a sync and a Job run, the metric views are re-created with their new comments (the `semantic` steps do this every run).
- Pipeline results and gold numbers do not change.

### Verified, and where
- Sandbox (Linux, Spark not installed here, so no Spark tests): Tier A 77 passed. Before editing anything, the generator reproduced all 57 existing tix contract, transform and audit files byte for byte (line endings aside), so regenerating cannot change anything else. A structural diff confirmed 114 property descriptions changed in 11 contracts and nothing else.
- Break-it checks: a hand edit to a generated contract, and a missing entry in the descriptions table, both fail `tests/test_descriptions.py`; the rewritten governance test fails when its placeholder is made real. While writing, the guard test also found three real leftovers (fbl doubles, triples and "Team name.") that are fixed here.
- Line endings preserved per file (CRLF for the fbl files, SQL and tools; LF for the tix semantic contracts and the docs).
- NOT verified in your workspace: that Databricks accepts the metric views with the new `comment:` lines (the key is already used elsewhere in these files), and every `governance`, `probe` and certification step.

## Update 7: 2026-12-04. The `tix-platform` Job is now in git
This zip contains Updates 2 to 6 as well. Apply it instead of Update 6, not after it.

### Why
Item #1 from the review. You pasted the Job as YAML from the UI. It is saved as `resources/tix_platform.job.yml`, unchanged apart from a comment header. Before this, the Job (the thing that actually runs your pipeline) existed only inside Databricks.

### What changed
- New `resources/tix_platform.job.yml` (picked up by `databricks.yml` through `include: resources/*.yml`). `databricks.yml`'s note about the Job being missing is updated.
- Two new tests in `tests/test_repo_consistency.py`: the job's task dependencies all resolve and have no cycle, every `run_tool.py` task names a tool that exists, and the file uses exactly one catalog. Each was broken on purpose (bad tool name, missing dependency, a cycle, a second catalog) and failed as it should.
- Tier A is now 72 passed, 1 skipped.

### Read before you run `bundle deploy`
- **Deploying does not adopt your existing job.** Without a bind the bundle creates a second job (`[dev <you>] tix-platform`) pointing at the same Volume and tables. To manage the existing job instead, run `databricks bundle deployment bind tix_platform <job_id>` first (the id is in the Job's URL). I have not run any of this: it needs your workspace.
- Paths and the catalog are hard-coded exactly as exported, so staging and prod would still point at dev. Parameterising them is a separate change.

### What the export shows (noticed, nothing changed)
- No `governance` task: comments and certification for fbl/tix are not applied by the Job yet. It would go after `pipeline`, next to `tag` (RUNBOOK 10b).
- `verify` depends only on `pipeline`, so it runs in parallel with `tag` and `train_model`.
- `lakehouse_tests` has `--min-passed 13`: a pin to raise deliberately when the Spark test count grows.
- No schedule and no failure notification (alerting is still open).

---

## Update 6: 2026-12-04. Bundle catalog, README, governance for fbl/tix, and the tix semantic layer
This zip contains Updates 2 to 5 as well. It is built on the Update 5 tree, so apply it instead of Update 5, not after it.

### Why
An agent review listed six gaps. I checked each one against the repo: all six were real. You asked me to fix four of them (2 to 5) and NOT to touch #1 (the `tix-platform` Job definition) until you understand it better. #1 is untouched.

### What changed
| # | Gap | Change |
|---|---|---|
| 2 | Bundle used catalog `mlb_dev`, everything else `pipeline_mlb_dev` | `databricks.yml` default and `dev` target now `pipeline_mlb_dev`. **Staging and prod are `pipeline_mlb_stg` / `pipeline_mlb_prod`: I GUESSED these, change them to your real names.** RUNBOOK section 1 now says branch `main`. |
| 3 | README was stale | Rewritten for two products (fbl, tix). The Lahman route is marked not runnable. A test now checks that every path in its layout block exists |
| 4 | No governance code for fbl/tix tables | New `tools/governance_sql.py`, run as `run_tool.py governance`. Table and column comments come from the contracts; `--certify` is gated on a passing verification for the run id. Dry run by default. Not yet added to the Job (that is Job wiring, see #1). RUNBOOK 10b |
| 5 | Catalog pages cited `tix.semantic.mv_*` that did not exist | Built them: three metric views (`mv_sales`, `mv_installments`, `mv_engagement`) with three semantic contracts. Two pages and the product page that cited missing objects now point at real tables. `catalog_tool.py lint`: 0 errors, 0 warnings |

Other changes:
- **Bug fix** in `src/lib/contract_checks.py`: the freshness check stripped only the `fbl_` prefix when looking up a table, so every tix view would have failed its SLA check. Found by reading, proven by reverting the fix.
- **Bug fix** in `tools/catalog_tool.py`: it escaped quotes by doubling them. In Spark SQL `'It''s'` is two adjacent literals and silently drops the quote (verified on Spark 3.5.1). Now backslash-escaped. The wrong docstring claim that a `test_catalog_tool.py` existed is corrected.
- `tools/probe_workspace.py` has two new probes: do comments survive a publish-style overwrite, and is the certification tag syntax accepted.
- Plan is now 53 steps / 56 printed lines (was 50 / 53). `rule_inventory.json` gained one line, `tix|semantic: 3`. Both pinned counts failed Tier A first, as designed, and were updated on purpose.
- `deploy/sync.yml` ships `sql/tix/metric_views`. `tests/test_policy_spark.py` kept its own copy of that list and failed until updated: two lists that must agree is the bug pattern to watch.

### What I verified, and where (sandbox only, local Spark 3.5.1)
- Tier A: 70 passed, 1 skipped (streamlit not installed here), 44 deselected. Lint: 54 contracts, 0 errors, 3 old Lahman warnings.
- Slow tix run: 9 passed in 155 s, including two tests that break a view on purpose and must fail. The three views reproduce the recorded numbers on real tix gold (fee revenue 26,846.06; total earnings 29,958.81; closed 620 ever / 619 now; 300 plan orders).
- New tests were broken on purpose to prove they can fail: the certification gate, quote escaping (in both tools), the bundle catalog name, a README path, a catalog reference to a missing table, the sync list.
- Non-slow Spark tier: 34 passed after the helper fix above.

### NOT verified (read this)
- **`CREATE VIEW ... WITH METRICS` and `MEASURE()` have never run in your workspace.** Locally the views run through a plain-SQL stand-in (`metric_view_executor` in `tests/helpers.py`). That proves the logic and the contracts, not that Databricks accepts the syntax or types. The first real Job run, and the `probe`, will.
- `SET TAG ... certification_status`, and whether comments survive the gold overwrite: both designed from the docs, both probed but not yet run.
- The governance task is not in your Job. The staging/prod catalog names are guesses.
- Left alone: leftover `mlb_dev` in notebook widgets and the handbook, and a stray `data/RUNBOOK.md`.

### What to expect after applying
- `py -m pytest -m "not spark"`: 70 passed, 1 skipped (or 71 passed if streamlit is installed).
- `py tools\sync_to_volume.py --dry-run` lists the three new view definitions as new and must not print STOPPED.
- Then re-sync, run the `probe`, and send its output back before you trust the semantic layer.

### About #1 (not done, on purpose)
The `tix-platform` Job was made by hand in the Databricks UI, so its definition (tasks, parameters, order, schedule) exists only in Databricks, not in git. If it were deleted or edited, git could not rebuild it. The fix is to export it as YAML into the bundle. I have not done that.

---

## Update 5: 2026-12-01. Publish guard, workspace probe, and Ardoq and CI removed
This zip contains Updates 2, 3 and 4 as well. It is built on the Update 4 tree, so apply it instead of Update 4, not after it.

### Why
You asked to drop Ardoq and CI and to build the early steps of the plan. Step 1 (trust the machinery) and Step 2 (probe before building) are done here. Step 0 is mostly Job settings (below). Steps 3 and 4
(tix semantic layer, incremental load, alerting, security, performance) are deliberately NOT started: they depend on what the probe finds and on decisions only you can make (see the questions in the chat).

### What changed
| Area | Change |
|---|---|
| **Publish guard (Step 1)** | New `src/lib/publish_guard.py`. `build()` records an audit-time fingerprint of each staged gold table; `publish()` refuses a table that changed since (closes risk 1). Every publish is logged per table in `governance.gold_publish_log`; `verify` gets a new check `gold_from_one_run[<product>]` (risk 2 is accepted in writing and made detectable). Files: `lakehouse/stages/gold.py`, `lakehouse/governance.py` (two new governance tables), `tools/verify_run.py` |
| **Tests** | `test_bypass_attempts.py`: risk 1 is now a normal passing test, plus a missing-fingerprint test, plus a crash-detection-and-healing test; the all-or-nothing test stays as a strict xfail labelled ACCEPTED. `test_verify_run.py`: expects the new check; its restore step now does a full gold run. `test_version_stamp.py`: new test that the zip ships every tool and module the Job imports |
| **Workspace probe (Step 2)** | New `tools/probe_workspace.py`, registered in `run_tool.py` (`probe`) and in the zip build list. See RUNBOOK 2.4 |
| **Removed** | `ardoq/` (could not be tested) and `docs/ci_example/` (CI dropped for now). README, PROJECT_CONTEXT, DATA_CONTRACTS, EXERCISES and one notebook comment no longer point at them. Both are recoverable from git history. `databricks.yml` still has one comment about GitHub Actions credentials: harmless, left alone. Exercises 23 to 29 were deleted and their numbers left unused |
| **Docs** | RUNBOOK 5c (decision on record), 2.4, two troubleshooting rows, open-items register |

### What to expect after applying
- `py -m pytest -m "not spark"`: **57 passed, 1 skipped** (was 56).
- `py tools\sync_to_volume.py --dry-run`: `lint ok: 51 contracts`, no `STOPPED`.
- The `lakehouse_tests` task: still **13 passed**; the skipped count rises by 2 (two new local-only tests skip inside Databricks).
- After a Job run: `SELECT * FROM pipeline_mlb_dev.governance.gold_publish_log` has one row per gold table (11 tix + 3 fbl = 14), all from the same run id, and `verify` shows `PASS gold_from_one_run[fbl]` and `[tix]`.
- The new governance tables are created by `setup`, so no manual DDL.

### Verified, and where
- Sandbox (Linux, Spark 3.5.1, plain parquet, NOT Delta or Databricks): the full Spark tier passes: bypass 10 passed + 1 expected failure, verify 6, FBL pipeline 2, tix 3, check families, policy, runner policy and CLI 17. Tier A 57 passed.
- Break-it checks: with the fingerprint comparison disabled the tamper test fails (`DID NOT RAISE`); with the probe removed from the zip list the sync stops.
- The fingerprint expression `xxhash64(*)` was checked on plain Spark only (order-independent; changes when a row is added; empty table gives `(0, '0')`). The probe re-checks it on Delta in your workspace.
- NOT verified in your workspace: everything above, and every `probe` line. Locally the probe was only run to confirm that each probe reports instead of crashing.

### Step 0 items that are settings or git commands, not code
1. `verify` task: add `"--fixture","seed7"` if `generate` uses seed 7 and the FBL files are the shipped ones (RUNBOOK 5.4).
2. Job email on failure: Job > Notifications > add your email for failure. No code.
3. Untrack the committed `.pyc` files (`.gitignore` already ignores them). In PowerShell, from the repo root: `git ls-files "*.pyc" | ForEach-Object { git rm --cached --quiet $_ }`, then commit.
4. The stale `platform-v3` branch (work lives on `main`): retire or fast-forward it when you decide.
5. Line endings (`.gitattributes`): NOT changed; see the question in the chat.

---

## Update 4: 2026-12-01. `--require-tested` failed with "no VERSION.json" although the file was there
This zip contains Updates 2 and 3 as well. Apply this one.

### What you saw
The `pipeline` task (started with `--require-tested`) ran `setup` fine, printing `code stamp 1bc9b5371054 | commit 800421f12082 | synced 2026-11-30T14:58:59Z`, then failed its `tested` step with
`--require-tested: no VERSION.json, so this code cannot be tied to a test run`. Every later step was skipped and the report was still written. The `verify` task did not run.
The `lakehouse_tests` task in the same Job was green: 13 passed, 19 skipped, one row recorded in `governance.test_runs`.

### Cause
The sync writes the code fingerprint into `VERSION.json` under the key **`content_fingerprint`**. `setup` reads that key (hence the stamp above). `lib/test_log.py: code_version()` read a key called
**`fingerprint`**, which does not exist, so it always returned an empty string, and `assert_tested` reported that as "no VERSION.json". The message was wrong too: the file existed, the key did not.
The tests could not catch it because `tests/test_verify_run.py` built its stand-in `VERSION.json` with the same invented key, so code and fixture agreed with each other and neither had ever read a file the real sync wrote.
Side effect already in your data: the green tests run recorded `code_version = ''` in `governance.test_runs`. That row can never match a real version, so it is harmless, but it is not evidence that any code version was tested.

### What changed (6 files)
| File | Change |
|---|---|
| `src/lib/test_log.py` | `code_version()` reads `content_fingerprint` (constant `VERSION_KEY`). It does not fall back to the old key: a fallback would hide the next drift |
| `tests/test_verify_run.py` | The fixture writes `VERSION.json` with `TL.VERSION_KEY` instead of an invented key |
| `tests/test_version_stamp.py` | **New, Tier A.** Runs the real `sync_to_volume.py` into a temp folder and checks `code_version()` returns the stamp the sync wrote; checks the wrong key does not count as a version; checks the skip count (next row) |
| `tools/run_tests.py` | The skip counter now also counts module-level skips raised at collection (missing `streamlit`, no `tools/`). Your run printed 19 skipped from pytest and recorded 17 |
| `docs/PROJECT_CHANGES.md`, `docs/RUNBOOK.md` | This entry; two troubleshooting rows; the open-items register |

### What to expect after applying
- `py -m pytest -m "not spark"`: **56 passed, 1 skipped** (was 53; the 3 new tests are in `test_version_stamp.py`).
- `py tools\sync_to_volume.py --dry-run`: `lint ok: 51 contracts`, no `STOPPED`.
- Sync, then run the Job. The tests task still reports **13 passed**, now **19 skipped** in the recorded line, and `SELECT finished_at, outcome, code_version FROM pipeline_mlb_dev.governance.test_runs ORDER BY finished_at DESC`
  shows a **non-empty** `code_version` equal to `content_fingerprint` in the Volume's `VERSION.json`.
- The `pipeline` task's `tested` step then prints `tested: 1 passing test run(s) on record for code version <fingerprint>`. This works inside one Job run because the order is sync, then tests, then pipeline: the sync changes the
  fingerprint, so the tests must run after every sync for the gate to open (that is the gate working, not a problem).

### Verified, and where
- Sandbox (Linux, Spark 3.5.1): the 3 new tests pass with the fix. With the two bugs put back (wrong key; counter hook removed) all 3 fail with the expected messages, so each test can fail. `tests/test_verify_run.py` and
  `tests/test_runner_policy.py` (which exercise `assert_tested`) pass: 15 passed.
- NOT verified in your workspace: the Job run after this fix, including the `tested` step and the `verify` task.

---

## Update 3: 2026-11-30. The tests task failed with `cannot import name 'test_log' from 'lib'`
This zip contains Update 2 as well. Apply this one, not both.

### What you saw
`ImportError: cannot import name 'test_log' from 'lib' (/Volumes/pipeline_mlb_dev/governance/pipeline/src/lib/__init__.py)`, raised while pytest collected six test files, and again in `run_tests.py`.
Good news inside it: the new `run_tests.py` (with `--catalog`, `--min-passed`) is now in your Volume zip, so the earlier stale-zip problem is gone.

### Cause (two things stacked)
1. **The Volume's synced `src/lib/` is stale**: it has no `test_log.py`. The zip is rebuilt from your checkout on every sync, but `src/` is only refreshed if `deploy/sync.yml` has the `src` entry, and the
   sync.yml delivered earlier had lost it (Update 2 restores it). So the zip was new and the `src/` folder old.
2. **My `tests/conftest.py` put `<root>/src` first on the import path**, so the tests imported `lib` from that stale folder while `lakehouse` came from the new zip: a mix of two versions.
   That is a flaw in my test setup, not in your pipeline: the pipeline itself runs only from the zip. Tests in the Volume must test the zip too.

### What changed (5 files)
| File | Change |
|---|---|
| `tests/conftest.py` | Adds `src/` and `tools/` to the import path **only in a repo checkout**. In the Volume the tests use the code inside `lakehouse.zip`, so a stale synced `src/` can no longer shadow it |
| `tools/run_tests.py` | Imports `lib.test_log` **before** pytest runs, so it always resolves from the zip |
| `tests/test_repo_integrity.py` | New test: `lib` and `lakehouse` must come from the same artifact (both from the checkout or both from the zip). Under the old conftest with a stale `src/` it fails with `mixed versions: ...`; with the fix it passes |
| `docs/PROJECT_CHANGES.md`, `docs/RUNBOOK.md` | This entry; the corrected skip count; one troubleshooting row |

### What to expect after applying
- `py -m pytest -m "not spark"`: **53 passed, 1 skipped**.
- Sync, then run the Job: the tests task reports **13 passed, about 19 skipped** and prints `recorded in pipeline_mlb_dev.governance.test_runs: passed`.
  (The skip count dropped from 24 because `test_verify_run.py` now skips as one module instead of six tests; the number to hold is 13 passed.)
- Query it: `SELECT finished_at, outcome, passed, code_version FROM pipeline_mlb_dev.governance.test_runs ORDER BY finished_at DESC` shows one row.
- Optional tidy-up: after the sync, `src/lib/` in the Volume should now contain `test_log.py`, `golden.py` and `integrity.py`. If it does not, the sync is still using a `sync.yml` without the `src` entry.

### Verified, and where
Sandbox (Linux): reproduced your exact error by making a synced `src/lib` stale in a Volume-shaped folder. With the fix, the same stale folder gives **13 passed** through `run_tool.py test --catalog ... --min-passed 13`.
The new test was run both ways (fails on the old conftest, passes on the new one). NOT verified in your workspace: the Job run.

---

## Update 2: 2026-11-30. Repairs found by comparing your repo with what was delivered

### What was wrong (found by diffing your uploaded repo against git history)
1. **Four pipeline stage files were deleted** in commit `d0ec249` (`lakehouse/stages/bronze.py`, `silver.py`, `report.py`, `semantic.py`, and `stages/__init__.py`).
   The runner imports all of them, so every pipeline run would have failed. Nothing in the delivered packages touches them; how they were removed is not
   visible from the repository. They are restored byte-for-byte from your own history (`d0ec249~1`).
2. **`deploy/sync.yml` had been replaced by an older copy** that no longer shipped `app`, `tools`, `src`, `sql` and `data`. That was an earlier delivery's mistake:
   it was built from a snapshot taken before you added those entries. Your pre-delivery version (which already contained the `policy`, `tests` and `pytest.ini` entries) is restored.
3. **The Job's source branch is probably stale.** `origin/main` holds your latest commit; `origin/platform-v3` stops at 2026-11-25 and has none of the new files.
   If the `sync_to_volume` task (or a Databricks Git folder) tracks `platform-v3`, it syncs old code. This is the likeliest reason `lakehouse.zip` in the Volume lacked
   `toolkit/run_tests.py` options and `lib/golden.py`. Open the Job, open the sync task, and check *Source > Branch*: set it to `main`.

### What changed (12 files)
| File | Change |
|---|---|
| `lakehouse/stages/__init__.py`, `bronze.py`, `silver.py`, `report.py`, `semantic.py` | **Restored** from your history |
| `deploy/sync.yml` | **Restored** to your version (adds back `app`, `tools`, `src`, `sql`, `data`) |
| `src/lib/integrity.py` | **New.** Checks that every stage exists and defines what the runner calls, that `sync.yml` still ships the required folders, and that `lakehouse.zip` contains every module on disk and every `toolkit.*` module `run_tool.py` asks for |
| `tools/sync_to_volume.py` | Runs those checks **before copying anything** and again on the built zip. A broken checkout now prints `STOPPED` and copies nothing (not skippable with `--no-lint`) |
| `tests/test_repo_integrity.py` | **New.** 8 Tier A tests; each reproduces one of the accidents above and proves the guard fails on it |
| `tests/helpers.py` | The destructive tests now also refuse to run when the environment says Databricks, in addition to the local-session check |
| `docs/RUNBOOK.md`, `docs/PROJECT_CHANGES.md` | Runbook chapter 0 (how updates are delivered), three troubleshooting rows, the measured test counts; this file is new |

### What to expect after applying
- The new/deleted-files filter above lists exactly 9 new files: the 5 stage files, `integrity.py`, `test_repo_integrity.py`, `PROJECT_CHANGES.md`, and no deleted ones. (`sync.yml`, `sync_to_volume.py`, `helpers.py` and `RUNBOOK.md` show as modified.)
- `py -m pytest -m "not spark"`: **52 passed, 1 skipped** (was 44 and 1; the 8 new tests are the integrity tests).
- `py tools\sync_to_volume.py --dry-run`: `lint ok: 51 contracts`, and no `STOPPED` line.
- After the real sync, the tests task should report **13 passed** (about 19 skipped; see Update 3) with your sync layout. Re-check the Volume zip:
  `zipfile.ZipFile(".../code/lakehouse.zip").namelist()` must contain `toolkit/verify_run.py`, `lib/golden.py`, `lib/test_log.py` and `lakehouse/stages/bronze.py`.

### Verified, and where
- Sandbox (Linux, local Spark 3.5.1): the repaired tree passes the fast tier (52), the real FBL golden-number and write-audit-publish tests (which run bronze, silver and gold, so they prove the
  restored stages work), and the new integrity tests. A real run of `sync_to_volume.py` into a temp folder copied your full layout; the same run on a tree missing `bronze.py`, and on a
  `sync.yml` missing the `policy` entry, each stopped with nothing copied. Running the tests task through `run_tool.py` against that synced folder with Databricks-style skipping gave **13 passed** (24 skipped at that point).
- NOT verified in your workspace: the Job run itself. The branch question in item 3 above is a hypothesis until you read the sync task's source.

---

## Update 1: 2026-11-27 and earlier (already in your repo)
Quality-action policy layer (`policy/dq_actions.yml`, `--env`); `publish()` refuses a gold run whose audit failed; check families and the `v_check_results` view; `governance.test_runs`;
`tools/run_tests.py` with `--min-passed`, `--catalog`, `--run-id`; golden numbers (`tests/golden/golden.json`) and the audit inventory; bypass-attempt tests; `tools/verify_run.py`;
`--require-tested`; tix golden tests; the consolidated `docs/RUNBOOK.md`.

---

## Note: your `git status` is noisy, and that hides real problems
Before this update your repo already showed about **210 modified files**. Almost all of them are the same file with Windows line endings (CRLF) against the repository's (LF): `git diff --ignore-space-at-eol --stat`
shows the real content changes only. With that much noise, a deletion looks like one more line in a long list, which is how the four stage files could go unnoticed. Suggested fix (your decision, because it
rewrites how git sees every file): add a `.gitattributes` containing `* text=auto`, or run `git config core.autocrlf true`, then `git status` should list only real changes. Until then, always use the
new/deleted-files filter shown in the apply steps.
