# Runbook: contract-driven lakehouse (fbl + tix)

One document for operating this project end to end. It replaces the three-part document series. Each phase of the roadmap adds or
fills a chapter, so this file is written while the details are fresh.

**How to read the status tags**

| Tag | Meaning |
|---|---|
| `[workspace-verified]` | Run in the real Databricks workspace and matched expectations. |
| `[sandbox-verified]` | Run on Linux with local Spark 3.5.1 and Java 21 (not Windows, not Databricks). |
| `[unverified]` | Designed and reasoned, never run. Treat as a hypothesis until it is. |
| `[TODO]` | Chapter or step not written yet (the roadmap phase that fills it is named). |

**Key numbers** (a run that does not produce these has changed behaviour: stop and find out why)

| Product | Check | Value |
|---|---|---|
| fbl | rows rejected / gold tables | 46 (batting 30, player 10, team 6) / dim_team 8, dim_player 31, fact_batting 53, ending in the intentional KICK BACK `[workspace-verified]`; pinned locally by `tests/test_fbl_pipeline.py` `[sandbox-verified]` |
| tix (seed 7) | valid ledger rows | 2,319 |
| tix | fee revenue / owned-inventory profit / total earnings | 26,846.06 / 3,112.75 / 29,958.81 |
| tix | closed sales ever / now | 620 / 619 |
| tix | plans closed / open | 107 / 193 |
| both | `--product fbl,tix --plan-only` | 56 numbered lines (53 steps + setup + contracts + report) `[sandbox-verified]`; it was 53 lines / 50 steps before the tix semantic views (Update 6) |
| both | contracts | 51 (13 source, 13 silver, 11 gold tix + 14 fbl/lahman) |

All fbl and tix numbers above were reproduced independently on local Spark 3.5.1 `[sandbox-verified]` (a tix-only run cannot work: `tix.silver.participant` depends on `fbl.silver.team`, so tix runs together with fbl). They are pinned in `tests/golden/golden.json`.

---

## 0. How updates to this project are delivered
One zip of the whole repository (no `.git`), `Databricks_N.zip`, plus an entry in `docs/PROJECT_CHANGES.md` that says what changed, how to apply it, and what to expect (test counts, `git status`).
Never apply single files: an old snapshot silently overwrote your own `sync.yml` once, which is why this rule exists. Attach your latest zip at the start of each working session so the next update
is built from your files. `tools/sync_to_volume.py` now refuses to copy from a checkout with missing stages, a `sync.yml` that dropped a required folder, or an incomplete `lakehouse.zip`.

## 1. Environments and where things live

| Thing | Value |
|---|---|
| Repo | `xavierharmon/Databricks`, project under `pipeline/`, working branch `main` (`platform-v3` is stale: it stops before Update 1) |
| Catalog | `pipeline_mlb_dev` (the bundle's default variable and dev target use the same name, enforced by `tests/test_repo_consistency.py`) |
| Runtime root (Volume) | `/Volumes/pipeline_mlb_dev/governance/pipeline` |
| Schemas | bronze, silver, gold, semantic, governance, ml, plus `*_stage` for write-audit-publish |
| Runtime reads from | the Volume copy written by `tools/sync_to_volume.py`, **not** from Git. `VERSION.json` says exactly which code ran |

Rules that follow from the design:
1. Contract edits belong in Git. A pruned sync folder is an exact mirror of the repo, so a hand edit in the Volume is deleted by the next sync.
2. Every run rebuilds all tables from all landed files (until incremental load lands: chapter 9).
3. Entity names are unique across products. Gold reads silver or *staged* gold, never published gold.
4. `generate` and `stage --reset` truncate.

---

## 2. First-time setup

### 2.1 Your laptop (Windows, PowerShell)
```powershell
cd path\to\Databricks\pipeline
python -m pip install pytest pyyaml
python -m pytest -m "not spark"        # the fast tier, no Spark needed
python tools/contract_tool.py lint     # expect: 51 contracts, 0 errors
```
Use `python -m pytest`, not bare `pytest`: on Windows the `pytest` command is often not on PATH.

### 2.2 A Spark environment for local Tier B tests (optional)
PySpark 3.5 needs Python 3.8 to 3.12. Python 3.14 will not do, and Java 8 "Client VM" (32-bit) is unreliable. Options, easiest first:
Conda (`conda create -n lakehouse python=3.11 openjdk=17`), WSL2 Ubuntu, GitHub Codespaces, Docker. Then
`python -m pip install pytest pyyaml pyspark==3.5.1` and `python -m pytest -m "spark and not slow"` (about 6 minutes); `python -m pytest -m slow` runs the full tix pipeline (about 3 minutes). `[sandbox-verified]` on Linux; Windows needs a
`winutils` workaround only for tests that write tables `[unverified]`.

### 2.3 Workspace
Serverless compute, Unity Catalog, the Volume above. Pass plain `/Volumes/...` paths everywhere (no `dbfs:` prefix) `[workspace-verified]`.

---

### 2.4 Probe what the workspace can do `[written, not yet run]`
Several planned pieces depend on features this project has never run on Free Edition. Run the probe once and send back its output; it decides the semantic layer, security, alerting and catalog-publish designs.
Add a Job task (or run it as a script task) with parameters: `["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code","probe","--catalog","pipeline_mlb_dev"]`.
It creates objects only in `pipeline_mlb_dev.zz_probe` and drops that schema at the end (`--keep` leaves it). It never fails the Job. Lines: `PASS` worked, `FAIL` refused (message says why), `INFO` a fact, `MANUAL` check by hand.
What it checks: time travel and `RESTORE`; the content fingerprint on Delta; a metric view with `MEASURE()` and its return types; a row filter and a column mask; whether a metric view honours a row filter on its source; whether
`system.access.table_lineage` and `system.billing.usage` are readable; outbound HTTPS to a few hosts (alert webhooks need it). It cannot check SQL alerts, app user authorization or the Discover page: those are listed as `MANUAL`.

## 3. Daily operations

Normal cycle:
```
edit contract / SQL / policy  ->  lint + tests (local)  ->  commit  ->  sync to Volume  ->  run Job  ->  read the report
```
1. `python tools/contract_tool.py lint`
2. `python -m pytest -m "not spark"`
3. `python tools/sync_to_volume.py --dry-run`, then the real sync (chapter 4).
4. Run the pipeline Job. Pass `--env dev` to the pipeline task so policy overrides apply (chapter 6).
5. Read the result: `governance.v_dq_summary`, `v_dq_open_rejects`, `v_contract_failures`, `pipeline_step_log`.

A run **ends in failure on purpose** when rows were rejected or a contract is broken (`--fail-on-rejects true`). The FBL run ending in the
intentional "KICK BACK" is the expected outcome. The report is always written first.

Failure policy: `--failure-policy stop` (default: skip everything after the first failure) or `isolate` (skip only steps that depend on a
failed one). Both still run the report. `[sandbox-verified]` by `tests/test_runner_policy.py`.

---

## 4. Deploy and sync

`tools/sync_to_volume.py` (config: `deploy/sync.yml`):
1. **Lints first.** Contract or policy lint errors stop everything: nothing is copied.
2. Compares by hash, copies changed files, deletes extras where `prune: true`.
3. Writes `VERSION.json` last. The runner logs it at setup.

Flags: `--dry-run`, `--verify`, `--prune`, `--dest`, `--commit`. A healthy dry run: 51 contracts, 0 lint errors `[workspace-verified]`.

What the sync now ships (new in this change): `policy/` (action overrides), `tests/` and `pytest.ini` (so Tier B can run in Databricks).
After a sync, `lakehouse.zip` also contains `lib/policy.py` and `toolkit/run_tests.py`.

---

## 5. Testing: Tier A locally, Tier B in Databricks

**Why two tiers.** Spark is built for clusters, so every Spark test pays JVM start-up and scheduling overhead. Plain-Python logic (plan order,
policy rules, lint) is tested without Spark in seconds. Spark-dependent behaviour is tested with Spark, less often.

| | Tier A | Tier B |
|---|---|---|
| Marker | none (`-m "not spark"`) | `@pytest.mark.spark` (`-m spark`) |
| Needs | Python + pytest + pyyaml | pyspark (+ Java for session tests) |
| Where | **your laptop, every change** | **Databricks**, after a sync (and optionally local) |
| Today | plan (10), policy (28), rule inventory (2), lint, app tests | In Databricks: runner policies (9), launcher (2), Spark smoke (2). **Local only** (they drop schemas): governance (1), check families (2), FBL golden numbers and WAP (2), bypass attempts (9, two of them open-risk), verification (6), tix golden and drill (3, slow: `-m slow`) |

### 5.1 Tier A on your laptop
```powershell
cd path\to\Databricks\pipeline
python -m pytest -m "not spark"        # about 1 second; skips are listed by -ra: a skip is not a pass
```

### 5.2 Tier B in Databricks `[workspace-verified 2026-11-25]`: 10 passed, 4 skipped in 20.8 s
The Job task runs `run_tool.py test`, which calls pytest against the **synced** `tests/` folder, so the tests exercise the same code,
contracts and policy your pipeline runs from.

1. **Sync** (chapter 4). Confirm `tests/`, `pytest.ini`, `policy/` and an updated `code/lakehouse.zip` are in the Volume.
2. **Create a Job** named `lakehouse-tests` (Jobs & Pipelines > Create job), one task:
   - **Task key:** `tests`
   - **Type:** Python script
   - **Script path:** `/Volumes/pipeline_mlb_dev/governance/pipeline/run_tool.py` (point at it the same way your existing `train` and `catalog` tool tasks do)
   - **Compute:** Serverless. Under *Environment and libraries* add the dependencies `pytest` and `pyyaml`.
   - **Parameters:**
     ```
     ["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code",
      "test","--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline",
      "-m","spark","--min-passed","13","--catalog","pipeline_mlb_dev","--run-id","{{job.run_id}}"]
     ```
3. **First run, one test only** (proves the plumbing before anything else): add `"-k","test_spark_session_works"` to the parameters.
   Expect `1 passed`. If it fails with *no module named pytest*, the environment dependencies were not applied.
4. **Full Tier B:** remove the `-k` pair. Expect **13 passed**: 9 runner-policy tests, 2 launcher tests and 2 Spark smoke tests `[expected: the first 10 were verified in your workspace on 2026-11-25; the 3 newer --require-tested tests were verified in a simulated Volume layout]`.
   Everything else **skips by design**: the tests that run the real pipeline and drop the pipeline schemas (golden numbers, bypass attempts, tix, check families, verification) refuse to run
   unless the Spark session is positively local-master, and the app tests are ignored when there is no `app/` folder. If your run shows a different number, trust the output and set `--min-passed` to match. Measured by running your real `sync.yml` into a temp Volume with Databricks-style skipping: **13 passed, about 19 skipped** `[sandbox-verified]`.
5. **Read the result in the task output.** `-ra` prints the reason for every skip. A non-zero pytest exit fails the task. (`run_tool.py` exits only on
   failure, so you do not trip the `sys.exit(0)` problem.)

How it fits the pipeline: run it **after a sync and before the pipeline Job** (add it as the first task of a release Job, or run it by hand). It does
not write to bronze, silver or gold. The suite deliberately contains nothing that writes to your real schemas. When the WAP and golden-number
tests are written they must use a scratch schema; a test that writes to `gold` is a bug.

**What the first workspace run proved:** pytest runs from a serverless script task, reads `tests/` and `pytest.ini` from the Volume, and the `spark` fixture
reuses the cluster session (the two Spark smoke tests passed). It does **not** prove pipeline results: the WAP and golden-number tests are still placeholders,
and no test has yet exercised the new governance tables or policy layer in the workspace (that needs a pipeline run, chapter 6.1 step 5).

### 5.3 What the tests guard (explain it to the team in one breath)
Data-quality rules check **today's data**. These tests check that **the machinery which enforces the rules** still works: order, failure
policy, atomic publish, policy overrides. A mutation check (break the code on purpose, watch the right test fail) is how each test earned trust.

### 5.4 Wiring the checks into the `tix-platform` Job `[unverified: designed from your Job screenshot, not yet changed or run]`
**What the Job looks like today**
```
sync_to_volume --+-- generate -> check -> deliver -> pipeline -> tag
                 +-- lakehouse_tests         (nothing depends on it)
                 +-- train_model             (depends only on sync)
```
Three problems, in order of importance:
1. **`lakehouse_tests` is a report, not a gate.** Nothing downstream depends on it, so it runs beside the pipeline and cannot stop it.
2. **`generate` and `deliver` run on untested code, and they are destructive** (`generate` and `stage --reset` truncate).
3. **`train_model` runs in parallel with `pipeline`,** but its input is the feature tables the pipeline builds, so it trains on the previous run's features.

**What it should look like**
```
sync_to_volume -> lakehouse_tests -> generate -> check -> deliver -> pipeline -> tag
                                                                         +-----> train_model
```
In the Job's Tasks view (each change is one *Depends on* edit):
- `generate`: Depends on = `sync_to_volume` **and `lakehouse_tests`**. Everything downstream is now blocked by a failing test (the default `run_if` is ALL_SUCCESS).
- `train_model`: Depends on = **`pipeline`** (replace `sync_to_volume`; it is still upstream transitively).
- `lakehouse_tests` parameters (the two new options record the result and make the gate honest):
  ```
  ["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code",
   "test","--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline",
   "-m","spark","--min-passed","13",
   "--catalog","pipeline_mlb_dev","--run-id","{{job.run_id}}"]
  ```
- `pipeline` parameters to confirm (I cannot see them): `--product`, `--env dev` (without it **no policy overrides apply**), `--failure-policy`, and `--run-id {{job.run_id}}`
  so that the gate's row and the pipeline's rows share a run id and appear together in `governance.v_check_results`.

- **New `verify` task after `pipeline`**, with *Run if: All done* (so it also audits a failed run). Parameters:
  ```
  ["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code","verify",
   "--catalog","pipeline_mlb_dev","--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline",
   "--run-id","{{job.run_id}}","--product","fbl,tix"]
  ```
  Add `"--fixture","seed7"` **only if** `generate` uses the default seed 7 and FBL uses the shipped files: the golden numbers are only true for that input. Without it, only the generic checks run.
  Generic checks: once per run, *run recorded* and *code was tested*; per product, *gold not empty*, *no publish after a failed audit* and **gold from one run** (new). For `fbl,tix` that is 8 lines.
- **Optional, for staging and prod: add `"--require-tested"` to the `pipeline` task.** It refuses to run code with no passing test run on record for its exact version, which also covers someone running `pipeline` directly.
- Final shape: `sync_to_volume -> lakehouse_tests -> generate -> check -> deliver -> pipeline -> { tag, train_model, verify }`.

**Where every check sits once it is wired**
| Job task | Checks it runs | Family (chapter 5b) |
|---|---|---|
| `sync_to_volume` | contract lint and policy validation, before anything is copied | `contract_lint` |
| `lakehouse_tests` | the gate: plan order, failure policy, launcher, a working Spark session | `code_tests` |
| `generate`, `check` | `check` compares the generated files with the generator's answer key (an independent check of the fixture; I have not read this tool) | not in governance tables |
| `deliver` | none (stages the landing files) | |
| `pipeline` | setup lint and policy; bronze structure; silver row rules; **gold build and audit, then publish only if every audit passed**; semantic checks; report | `contract_lint`, `source_structure`, `schema_conformance`, `row_quality`, **`wap_audit`**, `semantic_*` |
| `tag` | governance tags | |
| `train_model` | model must beat its baseline; results to `governance.ml_model_runs` | ML check (own table) |
| `verify` (new) | generic bookkeeping checks always; golden numbers with `--fixture seed7` | `post_run_verification` |

**Gaps still open**
1. **Two open risks in publishing** (chapter 5c): `publish()` copies what is in staging *now* rather than what was audited, and copies tables one at a time. Both are strict expected-failure tests today.
2. **The gate is not enforced for a direct run of `pipeline`** unless `--require-tested` is set, and even then it is a speed bump, not security: anyone who can write `governance.test_runs` can get around it. Real enforcement is permissions.
3. **Fixture checks apply to fixed input only.** Once incremental load and live data arrive, only the generic checks (and `bounds` / `reconcile` in semantic contracts) stay meaningful.
4. **No alerting** on Job failure yet (Phase 4), (tix now has three semantic contracts, Update 6, so `semantic_*` checks run for tix too; see 10b).

### 5.5 Tier C: running the pipeline for real inside Databricks `[TODO: design only, nothing here is built or verified]`
Isolation has to be by **catalog**: schema names (`bronze`, `silver`, `gold`, `gold_stage`, `governance`) are fixed in the contracts and the runner. So a scratch catalog is the safe way.
1. **First check (1 minute):** `CREATE CATALOG IF NOT EXISTS pipeline_mlb_test;`. Free Edition may not allow it; everything below depends on the answer.
2. **Subset to run:** `--product fbl --stages bronze,silver,gold --fail-on-rejects false --catalog pipeline_mlb_test` (exactly what the local test runs; gold-publish is included
   automatically). tix can follow once FBL works.
3. **Data:** the FBL CSVs must be on a Volume the cluster can read. Sync `data/fbl` to the pipeline Volume (`test_data/`), and have the test copy it into the scratch catalog's own Volume.
4. **Guards (non-negotiable):** the test refuses unless the catalog name ends in `_test` and differs from the pipeline catalog; it drops schemas only inside that catalog.
5. **Marker:** `@pytest.mark.databricks` (already registered in `pytest.ini`), so it never runs by accident in the ordinary Tier B task.
**No-scratch-catalog alternative:** a read-only check run after the real pipeline: assert the latest FBL run's rejected counts (46) and gold row counts (8/31/53) from `governance.dq_table_stats`
and `gold.*`. It cannot test WAP (that needs a deliberately failing audit) and it only covers the shipped data, but it needs nothing new in the workspace.


---

## 5b. Check families: what each kind of check is, where it lives, and how to tell them apart

**The one idea:** a check is defined by *what it tests* (the data or the code), *when it runs*, and *what happens when it fails*. Everything called a "check", "test",
"audit" or "WAP" in this project is one of the families below. WAP is not a family: it is a **position** (after the build, before the publish) that the gold audits occupy.

| Family | The question it answers | Defined in | Runs | If it fails | Recorded in |
|---|---|---|---|---|---|
| `contract_lint` | Are the contracts consistent with each other? | contracts, policy | sync, setup | nothing copied or run | `contract_results` (lint) |
| `contract_registry` | Which contract versions did this run publish? (an event, not a pass/fail check) | the runner | setup | n/a | `contract_results` (publish) |
| `source_structure` | Did the file arrive in the promised shape (columns, not empty)? | source contract | every run, bronze | run stops | `dq_rule_results` (BRZ-*) |
| `schema_conformance` | Does the table match its contract's columns and types? | source and silver contracts | every run | run stops | `contract_results` (schema) |
| `row_quality` | Is this row acceptable? | silver rules | every run, silver | per rule action: quarantine, dedupe, standardize, warn | `dq_rule_results` (silver) |
| **`wap_audit`** | **May this staged table become gold?** | gold rules, reconcile to silver (`GLD-RECON`), SQL audits, gold schema conformance | every run, **before publish** | **publish refused; gold keeps its last good version** | `dq_rule_results` (gold), `contract_results` (schema, gold) |
| `semantic_interface` / `semantic_behaviour` / `semantic_service` | Do the metrics exist, compute the promised values, and stay fresh? | semantic contracts | every run, after publish | run reports failure | `contract_results` (interface, test, sla) |
| `code_tests` | Does the pipeline's own machinery work (plan, failure policy, launcher, publish guard)? | `tests/` | before the pipeline (the gate) | gate fails, pipeline does not run | `test_runs` (new) |
| `post_run_verification` | Did the run produce what it should? (bookkeeping on any data; golden numbers on fixed input) | `tools/verify_run.py`, `tests/golden/golden.json` | after the pipeline | the verify task fails | `run_verification` (new) |

**Data contract checks vs code tests.** The first seven families test the **data**: they are written in YAML contracts, run on every run against whatever data arrived, and
write to the governance tables. `code_tests` test the **code**: they are written in `tests/`, run before a release on **fixed fixture data**, and used to leave no trace outside
the Job output (they now write `governance.test_runs`).

**Three look-alikes to keep apart**
| It sounds like | It is | Difference |
|---|---|---|
| WAP audit vs WAP test | The audit is a gold rule that runs every run. The test is a drill that *deliberately fails* an audit and proves nothing reached gold | The drill belongs in an isolated place (a local or scratch session), never in the real catalog |
| Golden numbers (tests) vs `expect` (semantic contract) | Golden numbers pin the output for **fixed input**. `expect` pins a value over **the data currently in the catalog** | `expect` breaks legitimately when the data legitimately changes. Fine for the fixed FBL data, a trap for live data (use `bounds` and `reconcile` there) |
| Overriding an action vs changing a check | The policy changes what a rule *does* (its action). The check itself is unchanged | Recorded separately in `dq_action_overrides`; the action that ran is in `dq_rule_results.action` |

**How to tell them apart**
- *In a contract:* the rule's `layer` says where it runs (`silver` = row decision, `gold` = WAP audit; every gold rule's action is `fail` and means "blocks publish"), `rule_type` says what it checks,
  `action` says what happens. The id prefix names the table (PLR-, TEAM-, FPJ-, ...). Code tests and golden numbers are **not in contracts at all**: they live in `tests/`.
- *In the logs:* `governance.v_check_results` is one view over all of it, with a `check_family` column (an unknown check type shows as `unclassified`, never hidden).
```sql
-- what happened in one Job run, by family
SELECT check_family, checks, checks_with_findings, findings
FROM pipeline_mlb_dev.governance.v_check_summary WHERE run_id = '<job run id>' ORDER BY check_family;
-- everything that blocked or would block gold in that run
SELECT subject, check_id, check_type, failed, description
FROM pipeline_mlb_dev.governance.v_check_results
WHERE run_id = '<job run id>' AND check_family = 'wap_audit' AND NOT passed;
-- the gate history, newest first
SELECT finished_at, suite, outcome, passed, failed, skipped, code_version
FROM pipeline_mlb_dev.governance.test_runs ORDER BY finished_at DESC;
```
  Rows from the gate and the pipeline share a `run_id` only if both tasks are given `--run-id {{job.run_id}}`.

**Which check do I add?**
| I need to... | Add |
|---|---|
| require a column, or its type | source or silver contract schema (+ the matching rule: lint enforces the pairing) |
| decide what happens to a bad row | silver rule with an action |
| refuse to publish a table unless it is right as a whole | gold rule or `sql_audit` (a WAP audit) |
| promise what a metric means or how it behaves | semantic contract (`reconcile`, `expect`, `bounds`) |
| prove the runner, plan, policy or publish logic behaves | pytest, Tier A if it needs no Spark |
| prove a known answer on fixed data does not change | golden-number test (and, for fixed data only, a semantic `expect`) |

---

## 5c. How the checks can be bypassed, and what catches each `[sandbox-verified]`

Every row in the first table was run for real against the FBL pipeline (`tests/test_bypass_attempts.py`). Read it as a map of what the write-audit-publish (WAP) audits can and cannot see.

| Attempt | What happened | What caught it |
|---|---|---|
| Gold table emptied | **Blocked** | `GLD-RECON` (0 rows vs 8 in silver) and the `rowCount > 0` schema check |
| Duplicate keys | **Blocked** | `GLD-004` (unique) and `GLD-RECON` |
| A column dropped | **Blocked** | Schema conformance ("declared columns exist") |
| NULL in a required column | **Blocked** | `GLD-001` (not null) |
| **Wrong values, right shape** (`height_in + 1`, `hr + 1`) | **Published; every audit passed** | Only the golden fingerprint (sum of each numeric column) |
| **Silver corrupted** (2 teams lost), then gold rebuilt | **Published** (6 rows) | Only the golden fingerprint: gold is audited *against silver*, so it agrees with wrong silver |
| **Staging table changed after its audit passed** | **Published** 9 rows when 8 were audited | Nothing: open risk |
| **Crash halfway through publishing** | Gold became a **mix of two runs** | Nothing: open risk |

**What this teaches**
1. *An audit only catches what it describes.* No rule says "height is 1 inch too big", so nothing objects.
2. *Audits compare gold with silver.* If silver is wrong, gold agrees with it. Catching that needs a reference outside the pipeline: golden numbers on fixed input, reconciliation to the source on live data.
3. *Counts are not values.* A table can keep every row and key and still be wrong, which is why the golden file pins the sum of every numeric column and not only row counts.
4. *The audits themselves can be deleted.* A gold table with its unique-key audit removed produces the same counts and sums. `tests/golden/rule_inventory.json` pins the 150 rules so removing one is a visible, reviewed change.
5. *A control you can switch off is a speed bump unless permissions enforce it.*

**Other ways around the controls** (reasoned from the code; not all run)
| Route | Effect | What limits it |
|---|---|---|
| `--fail-on-rejects false` | Run exits 0 although rows were rejected | Use it only for fixture runs; `v_dq_summary` still shows the rejects |
| No `--env` | Policy overrides silently not applied (by design, the safe direction) | A setup log line; an empty `dq_action_overrides` |
| A policy downgrade | Rows that were quarantined now pass | Reason, approver, expiry, MAJOR bump, `dq_action_overrides`, and the golden numbers move |
| Running `pipeline` directly | Skips the gate | `--require-tested`; `verify` check `code_was_tested` |
| Lowering `--min-passed` or selecting fewer tests | A weaker gate | `test_runs` records the suite and the counts |
| Editing a golden number to match wrong output | Hides a regression | Change `golden.json` only with `LAKEHOUSE_UPDATE_GOLDEN=1` and a reviewed pull request |
| Deleting an audit | Weaker WAP | The rule-inventory test; `contract_tool.py diff --git-ref` |
| `--stages gold` against stale silver | Audits pass against old data | Semantic freshness checks; `verify` |
| Skipped tests | Look like passes | `-ra` lists skips; `--min-passed` |

**The two former open risks: one closed, one accepted in writing (Update 5, `[sandbox-verified]`, not yet run in the workspace)**

*1. Stage changed between audit and publish: CLOSED.* `build()` now records a fingerprint of each staged gold table when its audit is done (`governance.gold_audit_fingerprint`: row count plus an
order-independent sum of a 64-bit hash of every row). `publish()` recomputes it for every table it is about to copy and refuses, before copying any, if one differs or has none
(`StageFailure: refusing to publish: a staged table is not what was audited`). Tested by tampering with a staged table (`test_publish_refuses_a_stage_table_changed_after_its_audit`),
and the test was shown to fail with the comparison disabled. Why a fingerprint and not a pinned Delta version: it behaves identically on plain Spark and Delta, so the sandbox can prove it, while
`VERSION AS OF` on Unity Catalog tables is not yet confirmed here (the `probe` tool checks it in your workspace). Limits: it is not cryptographic (it stops accidents and casual edits, not a crafted collision),
and someone who can write `governance.gold_audit_fingerprint` can forge it, like every other control table.

*2. Partial publish: ACCEPTED, with detection.* Databricks has no multi-table transaction, so a crash between two table copies can leave gold from two runs. We do not try to prevent it. Instead
`publish()` writes one row per copied table to `governance.gold_publish_log`, and the `verify` check `gold_from_one_run[<product>]` fails when a product's gold tables were last published by different runs
(or only some were ever logged). Recovery is to **run the Job again**: it rebuilds and republishes every table from silver (`test_a_partial_publish_is_detected_and_healed`). Also note that a
manual single-entity run (`--entities`) republishes one table by design, so `verify` will report a mix until a full run follows: that is the check working, not a fault.
The strict expected-failure test `test_publish_is_all_or_nothing` stays as the visible record that this is accepted, not solved.
*Decision on record (2026-12-01):* accepted because the consumers are a learning project and a re-run heals it. Revisit if gold ever feeds something that must never show a mix: the larger fix is to write
each gold table as a new versioned table and switch a view in one step.

**Changing a golden number on purpose**
1. Understand why the result moved. Bump the contract version and write the changelog entry if a rule or transform changed.
2. `LAKEHOUSE_UPDATE_GOLDEN=1 python -m pytest tests/test_fbl_pipeline.py` (and `tests/test_tix_pipeline.py` with `-m slow`) rewrites that section, then skips. For the audits: `LAKEHOUSE_UPDATE_GOLDEN=1 python -m pytest tests/test_rule_inventory.py`.
3. Read `git diff tests/golden/`. Get the pull request reviewed by someone else. Then sync.

---

## 6. Changing what a quality rule does (action policy)

Contracts own rules. `policy/dq_actions.yml` is a thin per-environment layer that can change a rule's **action** (`warn` < `quarantine` < `fail`).

Why it is shaped this way: a second source of truth for rules would let contract and runtime disagree. So the policy can only name an existing silver
rule, only change its action, and lint rejects everything else.

| Rule | Why |
|---|---|
| Silver rules only, declared action `warn`/`quarantine`/`fail` | Gold rules always assert (an override would change nothing); `dedupe`/`standardize` are mechanical corrections |
| Needs `reason` and `approved_by` | Every override is a recorded decision |
| **Downgrade** (more bad data gets through) needs `expires` | Leniency must end. After the date the runner ignores it and uses the contract's action |
| Downgrade is a **breaking change**: MAJOR bump of `version` | It changes future results. Also breaking: removing a stricter override, extending an expiry, widening to another env |
| Any change needs a version change | The file's history is the audit trail |
| Applied only with `--env dev|staging|prod` | No `--env` = no overrides: a run that forgot where it is never inherits another environment's leniency |

### 6.1 Procedure
1. Edit `policy/dq_actions.yml`; bump `version` (MAJOR if it lets more through).
2. `python tools/contract_tool.py lint` (validates the policy too).
3. `python tools/contract_tool.py policy-diff --git-ref origin/main` (classifies the change; fails if the bump is wrong).
4. `python -m pytest -m "not spark"`.
5. Commit, sync, run the Job with `--env dev` first.
6. Confirm in the audit tables (6.2). Check the answer-key numbers moved the way you intended.

### 6.2 Audit trail `[sandbox-verified]` (tables and logic; SQL below not yet run in the workspace)
Three layers: **Git** (who changed the file, when, why), **`governance.dq_policy_history`** (every version of the policy that ever ran, keyed by checksum),
and **`governance.dq_action_overrides`** (one row per override evaluated in every run: declared action, effective action, direction, status, reason,
approver, expiry, policy version and checksum). `governance.dq_rule_results.action` already records the action that actually ran, because the engine reads
the effective rules.
```sql
SELECT * FROM pipeline_mlb_dev.governance.v_dq_overrides_latest;                 -- overrides in the latest run
SELECT version, loaded_at FROM pipeline_mlb_dev.governance.dq_policy_history ORDER BY loaded_at DESC;
SELECT r.rule_id, r.action AS ran_as, o.declared_action, o.reason, o.approved_by, r.violations
FROM pipeline_mlb_dev.governance.dq_rule_results r
JOIN pipeline_mlb_dev.governance.dq_action_overrides o ON o.run_id = r.run_id AND o.rule_id = r.rule_id
WHERE r.run_id = '<run id>';
```
Status values: `applied`, `expired_ignored` (the date passed; the contract's action ran).

### 6.3 Decision on record
PLR-008 (the 900 lb player) stays a `warn` by decision. That is deliberate so SEM-FBLR-004 can demonstrate catch-it-later. Do not "fix" it without
re-baselining the answer key. To experiment, use the commented example in the policy file with `--env dev`.

---

## 7. Failure drills
`[TODO]` (grows with each lab). Ready now:
- **stop vs isolate:** make `bronze:batting` fail; with `stop` everything after it is skipped, with `isolate` only `silver:batting` and its dependents. Both write the report and exit non-zero.
- **Planted policy mistake:** add an override for a rule that does not exist; lint and the runner must both refuse it.
- **Expired downgrade:** set `expires` to yesterday; the run logs `expired_ignored` and the contract's action runs.
- **WAP drill** (local, written): `tests/test_fbl_pipeline.py` and `tests/test_bypass_attempts.py` break a gold audit on purpose and confirm published gold is unchanged; `tests/test_tix_pipeline.py` does it for tix. Chapter 5c lists what the audits can and cannot see.
- `[TODO]` Delta time travel and `RESTORE`.

## 8. Alert response `[TODO]` (Phase 4)
## 9. Incremental operations: backfill and replay `[TODO]` (Phase 3)
Acceptance test to write first: deliver the tix data in N batches; the end state must equal the key numbers above; re-delivering a batch changes nothing.
## 10. Catalog publish (domains, pages, products) `[TODO]` (Phase 5)
What goes where (corrected in Update 10): `publish` sends **domains and pages only** (Beta REST API). Data products are never sent: they reach Databricks as `data_product` tags on tables (the `tag` task) and as rendered docs (`render`). `publish` has no single-domain option; to try one, point `--catalog-dir` at a reduced copy (one domain, its pages, an empty `products/`) and read the dry run first. Never run `publish --apply` against a workspace you have not read the dry run for.
No API needed: `py tools\catalog_tool.py bulk-export` writes `docs/import/` (a sheet for creating the domains in the UI, one term file per domain, and the Genie Code prompts for Bulk import pages). Databricks has no file import for domains, and Bulk import pages is a Genie Code chat that proposes text, so compare before confirming. Related assets in the term files are full Unity Catalog names (`pipeline_mlb_dev.<schema>.<table>`), and a confirmed import came out Published in the first run, so check every Page's state straight afterwards. The whole workspace checklist, including domains and glossary, is `docs/WORKSPACE_TEST_PLAN.md`; the one-off Job for it is `deploy/workspace_test.job.yml`.

---

## 10b. Governance for the runner's tables (fbl, tix) and the tix semantic layer `[sandbox-verified: statement building; not run in the workspace]`
`sql/governance/*.sql` only ever covered the old Lahman tables. `governance` (in `run_tool.py`) does the same job for `gold.fbl_*` and `gold.tix_*` straight from the contracts.
Add it as a Job task AFTER the pipeline task. Dry run first (default, prints SQL):
```
["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code","governance","--catalog","pipeline_mlb_dev",
 "--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline","--product","fbl,tix"]
```
Add `--apply` to write comments. Add `--certify --run-id {{job.run_id}}` to also set the certified tag: it refuses unless that run has verification rows and all passed.
The `probe` tool checks that comments survive a publish-style overwrite and that the certification tag syntax is accepted. Workspace result (2026-12-08): comments do NOT survive an overwrite, and the real publish drops them too; since Update 18 the publish carries the contract's column comments itself (chapter 13.5).
**Who writes what (Update 9).** `tag` (`catalog_tool.py tags-apply`) writes TAGS only. `governance` is the only writer of table and column comments, from the contracts. Metric views carry their own comments inside their YAML. This replaced a state where both tasks wrote the table comment and the last one to finish won.

**In the `tix-platform` Job (`resources/tix_platform.job.yml`).**
- `governance` (`--apply`, no `--certify`) runs after `tag`. Tags and comments are then never changed at the same moment on one table, and the contract wording is what is left.
- **`certify` task (Update 14).** It runs last, after `tag`, `governance` and `verify`, with `--certify --run-id {{job.run_id}} --apply`. It must wait for `verify`: the gate opens when every verification row written so far passed, so a certify that does not wait for it can open on a half-written verification. **A closed gate now FAILS the task** (exit 1, with `CERTIFICATION NOT APPLIED` and `FAILING ON PURPOSE` in the log); comments are still written first. In a dry run (no `--apply`) a closed gate exits 0 and says what apply would do. Why it must run after every pipeline run: the metric views are re-created each run and lose their tags and certification (observed: after a re-run 13 tagged objects became 8). `certify` uses this run's id, so it certifies only what this run's `verify` vouched for. Known gap, not changed: the gate checks that the run has passing verification rows, not that this run is still the last one to publish gold (a manual certify of an older run id after another run re-published would still open). Not verified in the workspace until the Job is updated and run.
- **`verify` has no `--fixture`, by decision (Update 14).** `tests/golden/golden.json` pins the DEFAULT seed-7 generator; `generate` in this Job uses other settings (strong signal, more orders, other intervals), so the golden numbers would fail for good reasons. Without `--fixture`, `verify` runs only its 8 generic checks and does not compare business numbers on this data. `tests/test_verify_fixture_matches_generate.py` fails if `--fixture` is added while `generate` is not the golden input, or if `generate` goes back to the golden input and `--fixture` is still missing.
- First time: run `governance` WITHOUT `--apply` (dry run) from a one-off task, read the printed SQL, then rely on the Job's `--apply`.
- Column descriptions come from the contracts. For tix gold they are written in `tools/tix_gold_descriptions.py` (the contracts are generated; edit that file, run `python tools/build_tix_contracts.py`). `tests/test_descriptions.py` fails if a gold column or a metric-view field loses its description.

**Readiness report (Update 9): `run_tool.py readiness`. It never fails a task.**
```
["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code","readiness","--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline"]
```
Add `"--catalog","pipeline_mlb_dev","--live"` to also read Unity Catalog's information_schema (what is actually there). Each line starts with OK, GAP, UNKNOWN or INFO; the last lines are `READINESS ok=.. gap=.. unknown=.. info=..`, then `TO CLOSE` (each gap with its fix) and `ONLY YOUR WORKSPACE CAN ANSWER`. The Job file is not on the Volume, so run it from a repo checkout (`PYTHONPATH=src python run_tool.py --code-dir . readiness --pipeline-root .`) to include the Job checks. The `--live` part has not been run in a real workspace.

**Workspace test steps for what is not verified.** Do them in order; each says what a pass and a fail mean.
1. Sync Update 9 (the `sync_to_volume` task, or `py tools\sync_to_volume.py`), then put the new `governance` task in the live Job (bind the bundle, or add it by hand with the parameters in the YAML).
2. Probe. A one-off Job with one task: `run_tool.py --code-dir <.../code> probe --catalog pipeline_mlb_dev`. Read these lines: `metric_view_with_measure` (PASS: `WITH METRICS` and `MEASURE()` work), `comments_survive_a_publish_style_overwrite` (it FAILS in your workspace: an overwrite drops column comments; Update 18 makes the publish carry them, and `governance` stays as the safety net), `certification_tag_syntax` (PASS: the certify SQL is accepted).
3. Run the whole `tix-platform` Job. Read the `tag` output (`applied N statements, M skipped`) and the `governance` output (same shape). A skipped line names the statement and the reason.
4. Readiness against the real catalog: one-off task `readiness --pipeline-root ... --catalog pipeline_mlb_dev --live`. Expect OK on tables, comments, column comments and the data_product tag. A GAP on view columns after a good run means metric-view YAML comments do not show in information_schema; send the line.
5. Do comments survive the real publish? Answered 2026-12-08: before Update 18 they did not. Chapter 13.5 and Phase 10 of `docs/WORKSPACE_TEST_PLAN.md` check the fix.
6. Certification dry run: a one-off task `governance --catalog pipeline_mlb_dev --pipeline-root ... --product fbl,tix --certify --run-id <the run id of a finished Job run>` WITHOUT `--apply`. It prints `certification gate: open` or `CLOSED: <why>`, then the SET TAG statements. Only if step 2 passed `certification_tag_syntax` and the gate is open, repeat with `--apply`, then re-run readiness `--live` (the `certified` line counts the tagged tables).
7. The product itself, by hand: open Discover and the Domains page, then Genie One (`<workspace>/one`); ask a question about a tix or fbl metric, open "Thinking steps" and look for a Snippet. Whether Free Edition offers Domains, Pages and Ontology is not confirmed until you look.

Tix semantic layer: three metric views in `sql/tix/metric_views/` (`mv_sales`, `mv_installments`, `mv_engagement`), each with a semantic contract under `contracts/tix/semantic/`.
Contracts hold reconcile/bounds checks only. The seed-7 business numbers are pinned in `verify --fixture seed7`, not in the contracts, so live data will not break them.

## 11. Troubleshooting (environment lessons)

| Symptom | Cause and fix |
|---|---|
| `NameError: __file__` | Script tasks run files with `exec`, so `__file__` is undefined. Pass `--code-dir <.../code>` (tested in `test_launcher_works_without___file__`) |
| Task shows failed though the script succeeded | `sys.exit(0)` counts as failure in a Databricks script task. Exit only when non-zero (`run_pipeline.py` and `run_tool.py` already do) |
| Path not found | Use plain `/Volumes/...`, never `dbfs:/...`. `run_tool.py` needs `--code-dir /Volumes/.../code` |
| `pytest` is not recognized (Windows) | `python -m pytest`; install with `python -m pip install pytest` |
| `ModuleNotFoundError: pyspark` when running the runner | The runner imports pyspark at module level even for `--plan-only`. Use a Spark-capable Python |
| `Unknown pytest.mark.spark` warning | `pytest.ini` is not being read. In the repo the file was committed as `pytest.INI`: `git mv pytest.INI pytest.ini` (Linux and CI are case-sensitive) |
| Spark tests: `Cannot find catalog plugin class ... DeltaCatalog` | Delta jar not loaded. Local tests default to plain Spark; set `LAKEHOUSE_TEST_DELTA=1` only with internet access |
| Spark tests: `CREATE Hive TABLE ... not supported` | Needs `spark.sql.legacy.createHiveTableByDefault=false` (set in `tests/conftest.py`) |
| `Interrupted: 1 error during collection` in Databricks, `No module named 'data'` | A test file imported something that only exists in the repo (here the app). One collection error aborts the whole run even with `-k`. `tests/conftest.py` now ignores the app tests when `app/` is absent; do the same for any new repo-only test |
| `No module named 'toolkit.run_tests'` | `lakehouse.zip` in the Volume is stale: `tools/build_runner_kit.py` in the checkout lacks `"run_tests.py"`, or the sync did not rebuild the zip. Check `zipfile.ZipFile(".../code/lakehouse.zip").namelist()` |
| `run_tool.py` prints the usage line without `test` | The launcher in the Volume is the old one. Sync again and confirm `TOOLS = {"test"...` in the Volume copy |
| `governance.test_runs` is empty | The tests task was not given `--catalog`. Add `"--catalog","pipeline_mlb_dev"` to its parameters |
| `StageFailure: refusing to publish: this run's gold audit did not pass` | Working as designed: `gold.publish()` now checks the audit verdict itself (before this fix it only checked that an audit was recorded, so a direct call published a failed table). Read the named rule, fix the transform or data, rebuild |
| `verify` fails a `fixture_*` check | Either the input is not the fixture (did `generate` use default seed 7?) or the results moved. Read the printed expected-versus-actual. Never pass `--fixture` for live data |
| `verify` fails `code_was_tested`, or `--require-tested: no passing test run is recorded` | No passing test run exists for this code version: the tests task ran without `--catalog`, or the code was synced after the tests ran |
| Unknown marker error from pytest | `pytest.ini` now uses `--strict-markers`; the registered markers are `spark`, `slow` and `databricks` |
| `STOPPED: this checkout is incomplete or inconsistent` from the sync | `lib/integrity.py` found a missing or empty stage file, a `sync.yml` without a required folder, or (second message) an incomplete `lakehouse.zip`. The lines above `STOPPED` name the file |
| `ImportError: cannot import name 'bronze'` (or silver, semantic, report) | A stage file is missing from `lakehouse/stages/` or from `lakehouse.zip`. Restore it from git history (`git show <commit>:pipeline/lakehouse/stages/bronze.py`) |
| `cannot import name 'test_log' from 'lib' (/Volumes/.../src/lib/__init__.py)` | The Volume's synced `src/lib` is stale and was shadowing the zip. `tests/conftest.py` now uses only the zip in the Volume; also confirm `deploy/sync.yml` still has the `src` entry so the folder refreshes |
| The Volume's `lakehouse.zip` lacks something you know is in `main` | The sync task is reading another branch or an un-pulled Git folder. Open the sync task and check *Source > Branch* |
| `--require-tested: no VERSION.json` although `VERSION.json` exists and `setup` printed a code stamp | `code_version()` read the wrong key (`fingerprint`; the sync writes `content_fingerprint`). Fixed in Update 4; `tests/test_version_stamp.py` now runs the real sync to keep both sides in step |
| `governance.test_runs.code_version` is empty on a row | The row was written by the tests task before Update 4 (same wrong key). It never matches a real version; run the tests task again after the sync |
| pytest prints more skips than `test_runs.skipped` records | Collection-time skips were not counted; fixed in Update 4 (`tools/run_tests.py`) |
| `StageFailure: refusing to publish: a staged table is not what was audited` | A `gold_stage` table changed after its audit (or has no fingerprint for this run id). Working as designed. Find who wrote to `gold_stage`, then run the gold steps again so the table is rebuilt and re-audited |
| `verify` fails `gold_from_one_run[...]` | Gold tables were last published by different runs: a crash part-way through `gold-publish`, or a manual `--entities` run. Run the whole Job again; the next full publish heals it. `SELECT * FROM governance.gold_publish_log ORDER BY published_at DESC` shows which run published each table |
| Run fails at setup with `policy error` | `policy/dq_actions.yml` failed validation: the message names the rule and the problem. Fix and re-sync |
| An override seems ignored | Was the task started with `--env`? Check `governance.dq_action_overrides` for `expired_ignored`; check the env list in the override |
| `sync` STOPPED, lint errors | Nothing was copied by design. Fix the named contract or policy error |
| Plan test fails: step count | A contract was added or removed. Update `EXPECTED_STEPS` in `tests/test_plan.py` and the key-numbers table here, on purpose |

## 12. Open items register
Not verified in the workspace: `CREATE VIEW ... WITH METRICS`, real `MEASURE()` return types, Volume bundle reads, `tags-apply`, domain/page publish,
the app inside a workspace, the new governance tables and policy layer on a real pipeline run, ODCS validation with an official tool.
Known gaps: the tix semantic views are tested only through a plain-SQL stand-in locally (real `WITH METRICS` unverified); the `tix-platform` Job is now exported to `resources/tix_platform.job.yml` (Update 7) but NOT yet bound to the live job (see its header: bind before the first deploy, or you get a second job); no governance task is in that Job yet; staging/prod catalog names in `databricks.yml` are guesses; corrections/voids not modelled; whole-file reads each run (incremental load is the fix); two open publish risks (5c).
Verified in the workspace 2026-11-30: the tests task (13 passed, 19 skipped, row recorded in `governance.test_runs`) and the pipeline task's `setup` step and its `--require-tested` guard firing (it failed on a real bug, fixed in Update 4: wrong `VERSION.json` key).
Not yet run in the workspace: a pipeline run past `tested`, the `verify` task, `v_check_results`, the audit fingerprint and publish log (Update 5), and the `probe` tool.
Two publish risks: one closed (audit fingerprint), one accepted in writing with detection (5c).
Column comments and the gold publish (Update 18): the publish dropped them until `governance` ran (workspace-verified); the fix is sandbox-verified only until Phase 10 of the workspace test plan has been run.

## 13. Updates 17 and 18: the incremental-load experiment, the Delta lab, and the comment fix `[sandbox-verified; workspace steps listed below]`
One ordered checklist for everything these two updates added. Details and expected output for each step are in `docs/WORKSPACE_TEST_PLAN.md` (Phases 8, 9 and 10), `docs/DELTA_AND_LINEAGE_LAB.md` and `docs/INCREMENTAL_TEST.md`. A step is verified only when you have run it and pasted the result.

### 13.1 Apply
1. Unzip the newest `Databricks_N.zip` over your repo (the whole zip; never single files, section 0). `py -m pytest -m "not spark"` (count in the newest `PROJECT_CHANGES.md` entry), `py tools\sync_to_volume.py --dry-run` (no STOPPED), then sync for real, commit and push.
2. `lakehouse_tests` runs the Tier B tests from the synced Volume. A test file that imports a tool must skip itself unless it is in a repo checkout (the marker is the `lakehouse/` folder): that is what broke Update 17 once.

### 13.2 Phase 8: certify, the red gate, the e-mail
3. Add the `certify` and `readiness` tasks and the failure e-mail to the live Job (blocks in Phase 8). Run `tix-platform`: all green, `certify` says the gate is open and the run is the latest publisher of all 14 gold tables. `[workspace-verified 2026-12-08]`
4. Run `tix-platform-red-gate-test` with the default id (red, nothing certified) `[workspace-verified]`, with an OLDER real run id (red, "not the latest publisher": not yet run) and with the latest id (green) `[workspace-verified]`. Type run ids with no spaces: a trailing space made one check close for the wrong reason. Delete the Job afterwards.

### 13.3 Phase 9 probes, the Delta lab, the incremental experiment
5. Re-run the `probe` task (new lines) `[workspace-verified 2026-12-08]`: the Delta features, the Volume rename and hidden names, `column_lineage` all PASS. Then the UI probes T1 to T5 on a throwaway Job `zz-trigger-probe` (file arrival trigger, overwritten file, subfolder, shortest schedule, e-mail). Not yet run.
6. Delta lab: `docs/DELTA_AND_LINEAGE_LAB.md`, in a notebook, scratch schema `zz_lab` (gold is only read). Steps 1 to 4 `[workspace-verified]`. The rest are optional learning. Drop the schema at the end.
7. Incremental experiment (`deploy/incremental_*.job.yml`, pasted by hand, deleted afterwards). It overwrites the real `landing/tix` and the real tables with seed-7 data, so do not run `tix-platform` meanwhile and run it once afterwards. Order: variant A (arrival trigger, 3 batches), variant B (schedule), the full variant once, the manual golden check, then restore. PAUSE every trigger or schedule as soon as the drip ends. Report queries R1 to R5 are in Phase 9.

### 13.4 Clean up
8. Delete `zz-trigger-probe`, the four incremental Jobs, `tix-platform-red-gate-test`; `DROP SCHEMA IF EXISTS pipeline_mlb_dev.zz_lab CASCADE;`. Run `tix-platform` once to restore your own data.

### 13.5 The column-comment gap and its fix (Update 18) `[sandbox-verified; Phase 10 proves it in the workspace]`
- **Problem.** Gold is published with overwrite + overwriteSchema, recorded by Delta as `CREATE OR REPLACE TABLE AS SELECT`. A replace takes column definitions from the incoming data, and staging tables carry no column comments, so each publish wiped them; they returned only when `governance` ran. Evidence `[workspace-verified 2026-12-08]`: `DESCRIBE HISTORY gold.tix_dim_event` (replace at version 61, next comment commit at version 62, 3.5 minutes later), the lab experiment (comments survive only when the incoming DataFrame carries them), and an empty `comment` column on `gold_stage` tables. Tags and table comments are not affected.
- **Fix.** `src/lib/comments.py`: `gold.publish()` attaches the contract's column comments to the DataFrame it publishes, reads the table back, repairs any missing comment with `COMMENT ON COLUMN`, and logs which route worked (`column comments carried through the replace 12/12`). The write itself is unchanged. `governance` still writes table comments and stays the safety net.
- **Check it** with Phase 10 (a control run before the fix, the same run after, one SQL query and the history). If a line says `REPAIRED`, the carry does not take on this engine and the approach must change (comments on the staging table); send the lines.
- **What it does not change.** Each `COMMENT ON COLUMN` is one Delta commit even when the text is identical, so every `governance` run adds about 13 commits per table (version 152 on the event dimension after two weeks). That is history noise, not a fault; skipping comments that already match is a possible later change.
- **If you move to incremental loads** the tables persist and runs use MERGE or INSERT instead of a replace, so I expect the comments to stay without this fix (untested; lab step 5 now prints the comments before and after a MERGE so you can see).
