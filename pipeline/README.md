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
policy/                  per-environment data-quality action overrides
transforms/gold/         one SELECT per gold table;  transforms/audits/  whole-table SQL audits
sql/fbl/metric_views/    FBL metric views;  sql/tix/metric_views/  tix metric views
catalog/                 domains, glossary pages and data products as YAML (catalog_tool.py)
app/                     read-only Streamlit "Ticket analytics" Databricks App
data/fbl/                the shipped FBL CSVs (the fixture)
tools/                   contract_tool, sync_to_volume, catalog_tool, governance_sql, probe_workspace, verify_run, run_tests, generators
tests/                   Tier A (no Spark), Tier B (Spark), slow tier (full fbl+tix run); golden numbers in tests/golden/
docs/                    RUNBOOK, PROJECT_CHANGES, DATA_CONTRACTS, test plans and labs (the handbook will live in docs/handbook/)
databricks.yml, resources/   the Asset Bundle and the exported `tix-platform` Job (read the header of the Job file before deploying)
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

## First-time setup that is NOT automated

The Job's `deliver` task stages the tix files only. The FBL source files are uploaded by hand, once, from `data/fbl/` into the landing Volume,
one folder per entity: `/Volumes/pipeline_mlb_dev/bronze/landing/fbl/teams/teams.csv`, `.../fbl/players/players.csv`, `.../fbl/batting/batting.csv`.
The catalog, its schemas and the two Volumes (`governance.pipeline`, `bronze.landing`) are also created by hand (`sql/01_setup_catalog.sql` has the
first statements; it is older and also creates a table the runner no longer uses).

## Learn

`docs/DATA_CONTRACTS.md` explains the contract format. A handbook that walks the Job task by task is being written in `docs/handbook/` (chapters 0 and 1 exist: how to use it, and the whole system with one row's journey).
Hands-on labs for DQX, Genie Agents with benchmarks, and a "which tool catches which mistake" matrix are in `docs/labs/` (start with `docs/labs/README.md`). They are not part of the Job and are never synced.
The DQX shadow check, the reject outbox (rejected rows sent back with their reasons) and the reject-rate views are described in `docs/DQX_INTEGRATION.md`.
The notebook-era route (single notebooks, Lahman SQL, the lab handbook) was removed in Update 19; it is in `Databricks_19_removed.zip` and in git history.

## Data license
Lahman / Chadwick Bureau Baseball Databank (only its metric view definitions and semantic contracts remain) is CC BY-SA 3.0. The FBL and tix data are synthetic.
