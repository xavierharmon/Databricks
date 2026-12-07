# Contract-driven lakehouse on Databricks (FBL baseball + tix ticket marketplace)

A learning-and-reference project: a **bronze -> silver -> gold -> semantic** lakehouse that is steered by **ODCS v3.1 data contracts written in YAML**.
A script runner reads the contracts, derives the execution plan from them, enforces them, and always writes a report. Adding a table means adding
contracts (and a gold transform SQL file), not editing the runner.

**Where the truth lives:** `docs/RUNBOOK.md` (operations, check families, bypass analysis, troubleshooting) and the newest entry of
`docs/PROJECT_CHANGES.md` (what changed, how to apply it, what is verified and where). This README is only the map.

## Two data products on one engine

| Product | Data | Why it exists |
|---|---|---|
| `fbl` | Fictional Baseball League: teams, players, batting. Small, deliberately dirty CSVs with a planted answer key | Teaching DQ, quarantine, contracts and the labs |
| `tix` | Synthetic ticket marketplace made by `tools/generate_tix_data.py` (seed 7), with an answer key | A larger realistic slice: ownership ledger, fees, installment "closed sales", be-backs, identity stitching, ML features |

Everything is synthetic. Catalog `pipeline_mlb_dev`; runtime root `/Volumes/pipeline_mlb_dev/governance/pipeline`.

## Layout (all of these exist)

```
run_pipeline.py          launcher a Databricks Job (Python script task) runs
run_tool.py              launcher for the helper tools: test, verify, probe, generate, stage, check, identity, train, catalog
lakehouse/               the runner: plan, governance plumbing, one script per layer (stages/)
src/lib/                 shared engine: contracts, contract checks, DQ engine, policy, publish guard, test log
contracts/               ODCS contracts: source/ silver/ gold/ semantic/ (fbl) and tix/ (source silver gold semantic)
contracts_reference/     the FBL answer key for the lab handbook
policy/                  per-environment data-quality action overrides
transforms/gold/         one SELECT per gold table;  transforms/audits/  whole-table SQL audits
sql/fbl/metric_views/    FBL metric views;  sql/tix/metric_views/  tix metric views
catalog/                 domains, glossary pages and data products as YAML (catalog_tool.py)
app/                     read-only Streamlit "Ticket analytics" Databricks App
data/fbl/                the shipped FBL CSVs (the fixture)
tools/                   contract_tool, sync_to_volume, catalog_tool, governance_sql, probe_workspace, verify_run, run_tests, generators
tests/                   Tier A (no Spark), Tier B (Spark), slow tier (full fbl+tix run); golden numbers in tests/golden/
docs/                    RUNBOOK, PROJECT_CHANGES, DATA_CONTRACTS, the Script Runner Lab Handbook
databricks.yml, resources/   an Asset Bundle for the older notebook-era Jobs (see "Older routes")
```

## Daily commands (Windows PowerShell, Python only; no Spark needed)

```powershell
py -m pytest -m "not spark"                      # Tier A: expect all passed (see the newest PROJECT_CHANGES entry for the number)
py tools\contract_tool.py lint                   # contracts and metric view stamps agree
py tools\contract_tool.py plan                   # the execution plan the contracts imply
py tools\sync_to_volume.py --dry-run             # lints first, then shows what would be copied to the Volume
py tools\catalog_tool.py lint                    # catalog pages and products point at real contracts
```

Code reaches Databricks with `tools/sync_to_volume.py` (lint first, exact mirror, `VERSION.json` written last). There is no CI/CD; that was dropped on purpose.

## Run it in Databricks

A Databricks Job (`tix-platform`, a Python script task per step, created in the workspace) runs: sync, tests, generate, check, deliver, pipeline, then
tag / train_model / verify. Parameters for each task are in `docs/RUNBOOK.md` section 5.4. The key numbers a healthy run must produce are in the RUNBOOK
and in `tests/golden/golden.json` (FBL: 46 rejected rows, gold 8/31/53; tix seed 7: 2,319 ledger rows, total earnings 29,958.81).

## Learn

`docs/Script_Runner_Lab_Handbook.pdf` (Markdown source in `docs/script_runner_handbook_md/`) builds the pipeline one entity at a time, and each lab ends
with "break it on purpose". `docs/DATA_CONTRACTS.md` explains the contract format.

## Older routes (kept, partly retired)

* **FBL notebooks** (`src/notebooks/`, `resources/fbl_dq_pipeline.job.yml`, `docs/DQ_PIPELINE.md`): still works; its engine is `src/lib/fbl_pipeline.py`.
* **Lahman notebooks** (`src/notebooks/0*.py`, `resources/mlb_pipeline.job.yml`, `sql/metric_views/`, `sql/gold/`, `sql/governance/`): the original real-MLB route.
  **It does not run as shipped**: the Lahman CSVs (`data/lahman/`) and the silver SQL (`sql/silver/`) are not in this repo. Only its metric view definitions and
  semantic contracts remain. Treat it as reference, or restore those files from git history if you want it back.

## Data license
Lahman / Chadwick Bureau Baseball Databank (the original route) is CC BY-SA 3.0. The FBL and tix data are synthetic.
