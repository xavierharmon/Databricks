# Labs: DQX, Genie Agents and the catch matrix

Hands-on labs for two tools that are **not part of the pipeline**: DQX (Databricks Labs data quality library) and Genie Agents with benchmarks. Nothing here is run by the `tix-platform` Job, synced to the Volume, collected by pytest or read by the planner. Everything that writes does so only inside the scratch schema `pipeline_mlb_dev.zz_lab`, and `catch_matrix/J9_cleanup.sql` drops it.

## Start here

| Lab | File | Time | Uses |
|---|---|---|---|
| Track D: DQX | `DQX_LAB.md`, notebooks `dqx/D0` to `D7` | about 3 hours | serverless notebook compute only |
| Track G: Genie Agents and benchmarks | `GENIE_AGENTS_LAB.md`, `genie/questions.csv`, notebooks `genie/G2`, `G6` | about 4 hours | Genie quota, the SQL warehouse |
| Track J: the catch matrix | `CATCH_MATRIX_LAB.md`, `catch_matrix/J0` to `J9`, `dqx/D7` | about 2 hours | both |

The two tracks are independent. Do the two availability checks (D0 and G0) first: either can fail on Free Edition and that changes the plan. Then DQX before the Genie benchmarks (deterministic, no Genie quota), then Track J. The reasons are in `DQX_LAB.md` section 1.

## How to use a notebook

1. In the workspace: Workspace, your folder, Import, pick the `.py` or `.sql` file. (The files start with `# Databricks notebook source` or `-- Databricks notebook source`, so they import as notebooks.)
2. Run on **serverless**.
3. **Predict before you run**: every notebook starts with a prediction box. Write the prediction down, then run.
4. Copy the output you want to keep. Results go in the sheet at the end of each lab document.

## Status tags used in these labs

* **sandbox**: run on a Linux copy of the repo (DQX 0.17.2, datacontract-cli 1.2.12, pyspark 3.5.1, a local run of the real pipeline on the seed-7 fixture). It shows what the code does. It does NOT show what Databricks does.
* **docs**: read in the vendor documentation.
* **designed, not proven**: nothing has run it. Treat as a hypothesis until you paste the output.
* **workspace**: you ran it in Databricks and pasted the result. Nothing in these labs is at this level until you do it.

## Files

```
docs/labs/
  README.md                 this file
  DQX_LAB.md                Track D
  GENIE_AGENTS_LAB.md       Track G
  CATCH_MATRIX_LAB.md       Track J
  dqx/                      D0 install, D1 hello, D2 lint, D3 generate, D4 bronze, D5 coverage map, D6 explicit rule, D7 catch matrix (DQX side)
  genie/                    questions.csv (59 questions), G2 gold SQL versus metric view, G6 evaluation API and log
  catch_matrix/             J0 setup, J1 to J5 defects, J9 cleanup
tests/test_labs.py          guards (no Spark): labs stay out of the sync, SQL writes only to zz_lab, the question set is well formed
tests/test_labs_spark.py    every reference SQL runs against the real gold schemas (Spark, fast)
```

## Rules the labs follow

* Never write to `bronze`, `silver`, `gold`, `semantic`, `governance` or any real schema. Reads only.
* Copy a contract before you edit it. The lab folder on the Volume is `/Volumes/pipeline_mlb_dev/governance/pipeline/lab/`: the sync (`deploy/sync.yml`) has no destination called `lab`, so it neither copies into it nor prunes it.
* Do not run a lab step while the `tix-platform` Job runs: the pipeline fully replaces tables.
* Never put a token in a notebook. `DATABRICKS_HOST` and `DATABRICKS_TOKEN` belong in your shell only.
