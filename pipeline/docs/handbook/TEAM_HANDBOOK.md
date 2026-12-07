# Team Handbook: the contract-driven Databricks lakehouse

Audience: engineers who know basic SQL and Python but have never seen this repository and do not know Databricks internals.
Scope: everything under `pipeline/` (the repo root also holds a stray `notebooks/` and `sql/` folder, covered in section 3).

How this handbook was written: every statement was checked against the code in the repository on 2026-12-04. Where an existing document
disagrees with the code, this handbook follows the code and lists the disagreement in section 17. Claims about what has run inside a real
Databricks workspace come from `docs/RUNBOOK.md` status tags and are labelled as such; I could not verify them myself. What I did run on a
laptop: `python -m pytest -m "not spark"` (53 passed, 8 skipped, 4 deselected, Python 3.14, no Spark installed), `python tools/contract_tool.py lint`
(51 contracts, 0 errors, 3 warnings) and `python tools/contract_tool.py plan`.

Paths below are relative to `pipeline/` unless they start with a drive letter or say "repo root".

---

## Contents

1. What this project is, and why it exists
2. Glossary
3. Map of the repository
4. Architecture and end-to-end data flow
5. The datasets and domains (FBL, Lahman, TIX)
6. Data contracts
7. The data-quality engine, quarantine and the action policy
8. Write-audit-publish (gold) and semantic checks
9. Governance: comments, tags, grants, certification, governance tables
10. The business catalog and the Ardoq sync
11. The Streamlit app
12. Setup, configuration, deployment and running
13. Tests
14. Troubleshooting
15. Common tasks (add a table, a DQ rule, a metric view)
16. Where to go next
17. Discrepancies between the docs and the code, and known gaps

---

## 1. What this project is, and why it exists

It is a **learning-and-reference implementation of a lakehouse** on Databricks. A lakehouse is a data platform where raw files are turned,
step by step, into trusted tables that analysts can query with SQL. The step-by-step layering is called the **medallion architecture**
(bronze, silver, gold).

What makes this repository different from a typical tutorial:

* **Contracts drive everything.** Each table has a YAML "data contract" that states its columns, its quality rules, its owner and what it
  depends on. The runner reads the contracts and *derives* the build order, the typing SQL and the quality checks from them. Adding a table
  mostly means adding contract files, not editing pipeline code.
* **Bad data is set aside, not hidden.** Rows that break a rule go to a quarantine table with the reason, and the run ends in failure on
  purpose ("KICK BACK") so nobody ignores it.
* **Gold is gated.** Gold tables are built into a staging schema, audited, and only published if every audit passes.
* **Everything is evidence.** Every check writes a row to a `governance.*` table keyed by `run_id`, so a run can be explained afterwards with SQL.
* **Honesty about what is verified.** Docs and code comments say what was and was not run in a real workspace.

Three datasets ride on the same engine (details in section 5): a small deliberately dirty fictional baseball league (**FBL**, the teaching
set), a synthetic ticket marketplace (**TIX**, the larger realistic set) and the real **Lahman** baseball database (the original
notebook/SQL route and some metric views).

There are **two ways to run the pipeline**:

| Route | Status | How it runs |
|---|---|---|
| **Script-runner edition** (`run_pipeline.py` + `lakehouse/`) | Current and preferred. Used for FBL and TIX. | A Databricks Job "Python script task" (or a laptop) runs the launcher, which imports `lakehouse.zip`. |
| **Notebook route** (`src/notebooks/*`, `sql/*`, `resources/*.job.yml`) | Older, still wired into `databricks.yml`. Lahman (`mlb_pipeline.job.yml`) and a generated single-notebook FBL pipeline (`fbl_dq_pipeline.job.yml`). | Databricks Asset Bundle deploys notebook tasks. |

Important: the bundle (`databricks.yml`) only defines the two notebook-route jobs. **No bundle resource defines the script-runner Job**;
per `docs/RUNBOOK.md` that Job (`tix-platform`) is created by hand in the Databricks UI. See section 12.

---

## 2. Glossary

| Term | Plain meaning here |
|---|---|
| **Databricks** | A cloud data platform that runs Apache Spark and stores data as Delta tables. |
| **Workspace** | One Databricks deployment you log into (URL, users, compute, jobs). |
| **Unity Catalog (UC)** | Databricks' governance layer. Every table is named `catalog.schema.table`. UC holds permissions, tags, comments, lineage. |
| **Catalog / schema** | Top two levels of the UC namespace. Here the catalog is an *environment* (`pipeline_mlb_dev`, `mlb_stg`, `mlb_prod`) and schemas are *layers* (`bronze`, `silver`, `gold`, `semantic`, `governance`, plus `gold_stage`, `ml`). |
| **Volume** | A UC-governed folder of files (`/Volumes/<catalog>/<schema>/<volume>/...`). Used here for landed data files and for the synced code. |
| **Delta table** | The table format Databricks uses; supports overwrite, time travel and `RESTORE`. |
| **Serverless compute** | Databricks-managed compute with no cluster to configure. The jobs assume it. |
| **Job / task** | A scheduled or manual workflow made of tasks (notebook, Python script, SQL...). A *Python script task* runs a `.py` file. |
| **DAB (Databricks Asset Bundle)** | `databricks.yml` + `resources/*.yml`: a declarative description of jobs deployed with `databricks bundle deploy`. Has `dev`, `staging`, `prod` *targets*. |
| **Medallion architecture** | Bronze (raw, as delivered) then silver (typed, cleaned) then gold (business-ready star schema) then semantic (governed metrics). |
| **Bronze** | Raw copy of the file. In the runner every column is text; nothing is cleaned. Table names `bronze.<product>_<entity>`. |
| **Silver** | Typed, deduplicated, validated rows. Rejected rows are *not* here. |
| **Gold** | Star schema: `dim_*` (descriptive), `fact_*` (events/measurements), plus `feature_*` for ML. Contains no NULLs (optional text becomes the label `None`). |
| **Semantic layer / metric view** | A UC object (`CREATE VIEW ... WITH METRICS`, YAML 1.1) that defines measures and dimensions once; you query them with `MEASURE(name)`. Ratios are computed from summed parts, never averaged. |
| **Data contract** | A YAML file (ODCS v3.1 style) promising a table's shape, rules, owner, SLA and dependencies. Lives in `contracts/`. |
| **ODCS** | Open Data Contract Standard. The contracts follow its v3.1 structure; they have *not* been validated with an official ODCS tool. |
| **DQ (data quality) rule** | One check in a contract's `quality:` list, run by the `fbl-dq-engine`. Has an id (e.g. `PLR-003`), a `rule_type` and an `action`. |
| **Action** | What happens to violating rows: `dedupe`, `standardize`, `quarantine`, `warn`, `fail`. |
| **DQ gate** | A point where checks can stop the run. In the script runner: silver `fail` rules, gold audits (block publish), contract schema checks. In the notebook route: `04_quality_gate.py` running `sql/dq/*_checks.sql`. |
| **Quarantine** | `governance.dq_quarantine`: rejected rows with original record (`payload`), rule ids, status. Returned to the source owner. |
| **Kick back** | Ending the run in failure (message starts `KICK BACK:`) when rows were rejected or a contract is broken. Controlled by `--fail-on-rejects`. |
| **WAP (write-audit-publish)** | Build gold into `gold_stage`, audit it, publish to `gold` only if all audits passed. |
| **Policy (action policy)** | `policy/dq_actions.yml`: a per-environment override of a rule's *action*, with reason, approver and expiry. |
| **Golden numbers** | Pinned expected outputs on fixed input (`tests/golden/golden.json`) used by tests and `verify`. |
| **Data product** | A named bundle of contracts/tables for consumers, described in `catalog/products/*.yml`. (Also used loosely: `dataProduct: fbl` inside contracts means the product namespace.) |
| **Domain** | A business area (Sales, Events...) in `catalog/domains.yml`; contracts name theirs in `domain:`. |
| **Certification** | The governed tag `system.certification_status = certified` on gold/semantic assets. |
| **Ardoq** | An enterprise-architecture tool. `ardoq/sync_to_ardoq.py` mirrors UC assets, lineage and glossary terms into it. |
| **Genie** | Databricks' natural-language query feature; metric view synonyms and comments exist partly for it. |
| **Tier A / B / C** | Test tiers: A = plain Python, no Spark; B = needs Spark; C = real pipeline inside Databricks (design only, not built). |
| **Entity** | The short logical name of a table within a product (`team`, `player`, `fact_batting`), declared in `customProperties.entity`. |
| **Step** | One unit of work in the plan: `bronze:team`, `silver:team`, `gold:dim_team`, `gold-publish`, `semantic:mv_fbl_batting`. |

---

## 3. Map of the repository

```
Databricks/                         repo root (git)
  .gitignore                        blocks secrets, pycache, dist/, data/tix/, principals.yml ...
  notebooks/fbl_dq_pipeline.ipynb   exported copy of the generated FBL notebook (older route)
  sql/01_setup_catalog.sql          stray one-off: CREATE CATALOG/SCHEMAS for pipeline_mlb_dev (older route)
  pipeline/                         THE PROJECT
```

Inside `pipeline/`:

| Path | What it is |
|---|---|
| `README.md` | Original (Lahman-era) readme. Partly stale: see section 17. |
| `databricks.yml` | The bundle `mlb_lakehouse`: variables `catalog`, `analyst_group`, `apply_certification`; targets `dev` (default), `staging`, `prod`; includes `resources/*.yml`. |
| `resources/mlb_pipeline.job.yml` | Job `mlb_medallion`: 9 serverless notebook tasks for the Lahman notebook route. |
| `resources/fbl_dq_pipeline.job.yml` | Job `fbl_dq_pipeline`: 7 notebook tasks running one generated notebook with a `stage` widget. |
| `run_pipeline.py` | **Launcher** for the script runner. Finds `lakehouse.zip` (or a checkout) and calls `lakehouse.runner.main()`. Exits only on failure. |
| `run_tool.py` | Same idea for helper tools: `generate`, `stage`, `check`, `identity`, `train`, `test`, `verify`, `catalog`. |
| `lakehouse/` | The runner package. `runner.py` (order, failure policy, report), `plan.py` (derive order from contracts), `context.py` (`RunContext`), `cli.py` (shared args), `governance.py` (governance tables/views, contract publish, step log, policy apply, tested-gate), `contract_store.py`, `errors.py`, `stages/{bronze,silver,gold,semantic,report}.py`. |
| `src/lib/` | Shared library (zipped with `lakehouse/` as top-level package `lib`): `contracts.py` (load, lint, compile rules, typed SELECT, bundle, diff), `contract_checks.py` (schema conformance, semantic checks), `dq_engine.py` (rule engine), `policy.py` (action overrides), `integrity.py` (checkout/zip completeness), `golden.py`, `test_log.py`, plus notebook-route `fbl_pipeline.py` and `sql_runner.py`. |
| `src/notebooks/` | Notebook route: `00_setup` ... `07_governance` for Lahman, and generated `fbl_dq_pipeline.py` (built by `tools/build_fbl_notebook.py`; do not hand-edit). |
| `contracts/` | **The reference contract set** that runs: `source/ silver/ gold/ semantic/` (FBL + Lahman semantic) and `tix/{source,silver,gold}/`. 51 contracts total. |
| `contracts_reference/` | FBL-only answer key for the lab handbook (14 files). Compare to `contracts/` before relying on it; students are meant to write their own (a `student/contracts/` folder that is not in the repo). |
| `contracts_bundle.json` | Lint-checked single-file bundle of contracts (`contract_tool.py bundle`); optional upload alternative to YAML. |
| `transforms/gold/*.sql` | One `SELECT` per gold table (FBL 3, TIX 11). |
| `transforms/audits/*.sql` | Whole-table SQL audits run on staged gold (`chain_breaks`, `order_counts`, `session_counts`). Return rows = violations. |
| `sql/` | Numbered SQL for the notebook route (`setup`, `silver`, `gold`, `dq`, `metric_views`, `governance`, `manual`) and `sql/fbl/metric_views/` (FBL metric view definitions the runner uses). `sql/metric_views/` holds Lahman metric views, also used by the runner as definitions. |
| `policy/dq_actions.yml` | Per-environment DQ action overrides (currently `overrides: []`, version 1.0.0). |
| `data/fbl/` | The three dirty FBL CSVs (teams 15 rows, players 42, batting 84). |
| `data/dq/dq_rules.csv` | Legacy CSV of the 41 FBL rules (notebook route; regenerate with `contract_tool.py export-rules`). |
| `data/glossary/glossary_terms.csv` | Business glossary as code, loaded into `governance.business_glossary` by the notebook route's governance step. |
| `data/RUNBOOK.md` | A tiny stray file; the real runbook is `docs/RUNBOOK.md`. |
| `data/lahman/` | **Missing** (referenced by README and `01_land_files.py`). See section 17. |
| `data/tix/` | Git-ignored. Generated by `tools/generate_tix_data.py`. |
| `catalog/` | Catalog as code: `domains.yml`, `pages/<domain>/*.yml` (glossary), `products/*.yml`, `principals.example.yml`. |
| `ardoq/` | `sync_to_ardoq.py`, `config.example.yml`, `sample_metadata.json`, `readme.md`. |
| `app/` | Streamlit "Ticket analytics" app (`app.py`, `data.py`, `demo.py`, `app.yaml`, `requirements.txt`, `.streamlit/config.toml`). |
| `tools/` | CLIs. See the table below. |
| `deploy/sync.yml` | Config for `tools/sync_to_volume.py`: what is copied from the repo into the runtime Volume. |
| `tests/` | pytest suite (`conftest.py`, `helpers.py`, 14 test files, `golden/golden.json`, `golden/rule_inventory.json`). |
| `pytest.ini`, `requirements-dev.txt` | pytest config (markers `spark`, `slow`, `databricks`; `--strict-markers`); dev deps (`pytest`, `pyyaml`, `pyspark==3.5.1`, `delta-spark==3.2.0`). |
| `dist/runner_kit/` | Git-ignored build output of `tools/build_runner_kit.py`. |
| `docs/` | Existing documentation (section 16). |

`tools/`:

| Tool | Purpose |
|---|---|
| `contract_tool.py` | `lint`, `bundle`, `stamp`, `diff`, `policy-diff`, `compare --mine`, `plan`, `typed-sql`, `export-rules`. |
| `sync_to_volume.py` | Lint, then copy repo to the runtime Volume per `deploy/sync.yml`, build `lakehouse.zip`, write `VERSION.json`. |
| `build_runner_kit.py` | Build `dist/runner_kit` for manual upload (also builds the zip). |
| `catalog_tool.py` | `lint`, `render`, `tags-sql`, `tags-apply`, `publish [--apply]`. |
| `generate_tix_data.py`, `check_tix_data.py`, `stage_landing.py`, `identity_reference.py` | Make, verify, deliver and answer-check the synthetic TIX data. |
| `train_models.py` | Trains the purchase-propensity and installment-risk models. |
| `build_tix_contracts.py`, `tix_spec_ledger.py` | Generate the TIX contracts and gold SQL stubs from specs. |
| `make_fbl_data.py`, `build_fbl_notebook.py`, `render_sql.py` | Create FBL data; build the generated notebook; render `{{catalog}}` SQL for pasting. |
| `run_tests.py`, `verify_run.py` | Run pytest inside Databricks and record results; post-run verification. |

---

## 4. Architecture and end-to-end data flow

### 4.1 The big picture

```mermaid
flowchart LR
  subgraph Repo["Git repository (source of truth)"]
    C[contracts/*.yaml]
    T[transforms/gold + audits SQL]
    M[sql/*/metric_views SQL]
    P[policy/dq_actions.yml]
    CAT[catalog/ YAML]
    CODE[lakehouse/ + src/lib]
  end
  Repo -- "tools/sync_to_volume.py (lint first, VERSION.json last)" --> VOL[(Volume: /Volumes/catalog/governance/pipeline)]
  LAND[(Landing Volume: bronze/landing/fbl, tix)] --> RUN
  VOL --> RUN["Job: run_pipeline.py -> lakehouse.runner"]
  subgraph RUN_FLOW["One run (plan derived from contracts)"]
    S0[setup: schemas, governance tables] --> S1[contracts: lint, publish registry, compile rules, apply policy]
    S1 --> B[bronze: files as text + structure checks]
    B --> SV["silver: typed SELECT from contract + DQ rules"]
    SV --> G["gold: build in gold_stage + audit"]
    G --> GP[gold-publish: copy to gold only if all audits passed]
    GP --> SEM[semantic: create metric view + contract tests]
    SEM --> R["report: HTML + governance tables, fail on rejects"]
  end
  RUN --> RUN_FLOW
  SV -. rejected rows .-> Q[(governance.dq_quarantine)]
  RUN_FLOW -. evidence .-> GOV[(governance.* tables and views)]
  GP --> GOLD[(gold.*)]
  SEM --> MV[(semantic.* metric views)]
  GOLD --> ML[tools/train_models.py -> ml.* scores]
  GOLD --> APP[Streamlit app]
  ML --> APP
  MV --> BI[BI, Genie, analysts]
  CAT -- "catalog_tool: tags / pages" --> UC[Unity Catalog tags and Discover]
  GOLD --> ARD[ardoq/sync_to_ardoq.py]
  ARD --> ARDOQ[(Ardoq)]
```

### 4.2 How one run works (script-runner edition)

`run_pipeline.py --catalog C --pipeline-root R --data-root D [--product fbl|fbl,tix|all] [--env dev] ...` does this (see `lakehouse/runner.py`):

1. **Load**: the launcher puts `R/code/lakehouse.zip` (or a checkout) on `sys.path`. The runner loads all contracts from `R/contracts` (a `contracts_bundle.json` wins over YAML) and metric view SQL from `R/definitions`.
2. **Plan** (`lakehouse/plan.py`): build the step list and dependency graph from contracts. Dependencies come from `customProperties.dependsOn` / `alsoDependsOn` and from foreignKey `relationships` within a layer. The order is topological and alphabetically stable. Multiple products add cross-product dependencies (TIX participants depend on the FBL team table, so TIX cannot run alone). `--plan-only` prints the plan without running steps.
3. **setup** (`governance.ensure_objects`): create schemas `bronze, silver, gold, gold_stage, semantic, governance`, the governance tables and views. Logs `VERSION.json` details.
4. **tested** (optional, `--require-tested`): refuse to run unless `governance.test_runs` has a passing run for this exact code version.
5. **contracts** (`governance.publish_contracts`): lint all contracts, write the registry (`governance.data_contracts`, history keyed by checksum), compile rules into `governance.dq_rules`, and apply the action policy when `--env` is set.
6. **Steps** in plan order. Failure policy `stop` (default): after the first failure everything else is skipped. `isolate`: skip only dependents. A failure in setup/contracts always skips everything.
7. **report** always runs: summary text, an HTML file at `<data-root>/reports/pipeline_report_<run_id>.html`, and a non-zero exit (`DQFailure("KICK BACK: ...")`) if rows were rejected, a rule with action `fail` fired or a contract check is broken, unless `--fail-on-rejects false`.

`run_pipeline.py` exits only on failure because a Databricks script task that calls `sys.exit(0)` is marked failed.

### 4.3 What each stage does

| Stage | Reads | Writes | Fails when |
|---|---|---|---|
| bronze (`stages/bronze.py`) | CSV (or JSONL, kept as one `raw_json` text column) from `<landing>/<landingFolder>/`, all columns as text | `bronze.<product>_<entity>` (overwrite) | landing folder missing, expected columns missing, file empty (`rowCount > 0`) |
| silver (`stages/silver.py`) | bronze table | clean rows to `silver.*`; rejects/auto-fixes to `governance.dq_quarantine`; results to `dq_rule_results`, `dq_table_stats` | a `fail` rule fires, or schema conformance breaks. Quarantined rows alone do not stop the step |
| gold build (`gold.build`) | `transforms/gold/<entity>.sql` (or contract's `transformSql`) reading silver or *staged* gold | `gold_stage.*`, audit results | any gold rule violated (all gold rules are `fail`), reconciliation to silver differs, SQL audit returns rows, schema check fails |
| gold-publish (`gold.publish`) | `gold_stage.*` | `gold.*` | any of this run's gold audits or gold contract checks failed ("refusing to publish") |
| semantic (`stages/semantic.py`) | `definitions/<file>.sql` | the metric view, plus contract test results | interface, `reconcile`/`expect`/`bounds` test or freshness fails at severity `error` |
| report | governance tables | HTML + log | rejects, failed rules or broken contracts (unless `--fail-on-rejects false`) |

Silver SQL is **generated from the contracts** (`lib.contracts.typed_select(silver, source)`): you can print it with
`python tools/contract_tool.py typed-sql <entity> [--product tix]`. The typed SELECT keeps the original row as `_raw` JSON so a rejected
row can be returned exactly as it arrived.

Every run **rebuilds every table from all landed files** (bronze overwrites, silver rebuilds). Incremental/MERGE loads are a documented future step.

### 4.4 The notebook route (older)

* Lahman (`mlb_medallion` job): `00_setup` (SQL from `sql/setup`), `01_land_files` (copies `data/lahman/*.csv` into a landing Volume), `02_bronze_ingest`, `03_silver` (`sql/silver/*`), `04_quality_gate` (`sql/dq/silver_checks.sql`, then `gold_checks.sql`; severity `error` blocks, `warn` is recorded in `governance.dq_results`), `05_gold`, `06_metric_views`, `07_governance` (loads glossary CSV, applies comments, tags, grants, certification).
* FBL (`fbl_dq_pipeline` job): the same generated notebook run once per `stage` (`setup, contracts, bronze, silver, gold, semantic, report`), engine in `src/lib/fbl_pipeline.py`.
* SQL files separate statements with `-- COMMAND ----------` and use `{{catalog}}` tokens that `src/lib/sql_runner.py` renders. The SQL editor flags those tokens, so use `python tools/render_sql.py --catalog <name>` to paste.

---

## 5. The datasets and domains

### 5.1 FBL: Fictional Baseball League (the teaching set)

* Files: `data/fbl/teams.csv` (15 data rows), `players.csv` (42), `batting.csv` (84). Deliberately dirty, with a planted "answer key" in `docs/DQ_ANSWER_KEY.md` (duplicates, mis-cased values, conflicting duplicates, blanks, out-of-range values, an unknown team, a cascade from a rejected team).
* Contracts: 3 source, 3 silver, 3 gold (`dim_team`, `dim_player`, `fact_batting`), 2 semantic (`mv_fbl_batting`, `mv_fbl_roster`). 41 DQ rules (31 silver, 10 gold).
* Expected results (RUNBOOK key numbers, pinned by `tests/test_fbl_pipeline.py` and `tests/golden/golden.json`): 46 rows rejected (batting 30, player 10, team 6); gold `dim_team` 8, `dim_player` 31, `fact_batting` 53. The run ends in the intentional KICK BACK. Marked workspace-verified in the RUNBOOK.
* Known deliberate quirk: player P027 (900 lb) is only a `warn` (rule PLR-008), so it reaches gold; the roster semantic test `SEM-FBLR-004` surfaces it. Do not "fix" without re-baselining the answer key (RUNBOOK 6.3).
* FBL doubles as the shared **team reference**: TIX depends on `fbl.silver.team`.

### 5.2 Lahman (real MLB history)

* Real data (Lahman Baseball Databank 1871-2020, CC BY-SA 3.0). Used by the notebook route (silver/gold SQL under `sql/`, job `mlb_medallion`), and 3 *semantic contracts* in the runner set (`lahman.semantic.mv_batting`, `mv_pitching`, `mv_team_season`, definitions in `sql/metric_views/`).
* **The raw CSVs are not in the repository** (no `data/lahman/`), so the Lahman notebook job cannot run from this checkout as-is.
* The runner has no Lahman source/silver/gold contracts, so Lahman semantic contracts are not part of a runnable plan (`resolve_products` only treats products with a source contract as runnable).

### 5.3 TIX: synthetic ticket marketplace

* Generated by `tools/generate_tix_data.py` (default seed 7, plus an answer key and a `truth/` folder: never upload `truth/` or `answer_key/` to a landing zone). Output is git-ignored (`pipeline/data/tix/`).
* Entities: events, venues, participants, event participants, event tags, ticket inventory, ticket transactions (the ownership ledger: primary, resale, company resale, buyback), fee schedule, price changes, order plans (installments), payments, GA web events, customers.
* Contracts: 13 source, 13 silver, 11 gold: `dim_customer`, `dim_event`, `customer_person`, `customer_tag_affinity`, `fact_event_visit`, `fact_order_payment_status`, `fact_purchase_journey`, `fact_session_identity`, `fact_ticket_transfer`, `feature_plan_risk`, `feature_purchase_propensity`. 109 rules (84 silver, 25 gold).
* Business definitions worth knowing (from `catalog/pages`): **total earnings = fee revenue + owned-inventory profit**; a **closed sale** is an order whose net captured payments reach 80 percent of total (by amount, in cents); a **be-back** is a return visit to the same event page before buying (visits before purchase minus one, within 30 days); **identity stitching** links duplicate customer records and anonymous browsers to a person, with a trust level per method.
* Money is `DECIMAL(12,2)`. Revenue is reported on the sale date. Corrections and voids are not modelled.
* Key numbers for seed 7 (RUNBOOK): 2,319 valid ledger rows; fee revenue 26,846.06; owned-inventory profit 3,112.75; total earnings 29,958.81; closed sales 620 ever / 619 now; plans 107 closed / 193 open.
* **No TIX semantic contracts or metric views exist**, so `semantic_*` checks do not run for TIX and the app reads gold tables.
* ML: `tools/train_models.py` trains purchase-propensity and installment-risk models (time split, immature labels dropped, must beat a baseline), logs to `governance.ml_model_runs` and writes scores to `ml.*`.

### 5.4 Domains (business areas)

Defined in `catalog/domains.yml` and referenced by each contract's `domain:` field.

| Domain id | Covers |
|---|---|
| `baseball_operations` | FBL teams, players, batting (also Lahman metrics) |
| `events` | events, venues, participants, tags |
| `sales` with subdomains `sales/ledger`, `sales/payments` | ticket ledger, fees, profit; installment plans and closed sales |
| `customer` with `customer/identity`, `customer/engagement` | customer records, identity stitching; visits, be-backs, price at visit |
| `data_platform` | platform terms (medallion, data contract, data product, quarantine) |

---

## 6. Data contracts

### 6.1 Layout and naming

```
contracts/{source,silver,gold,semantic}/fbl_<layer>_<entity>.yaml      (also lahman_semantic_*.yaml)
contracts/tix/{source,silver,gold}/tix_<layer>_<entity>.yaml
```

Contract id convention: `<dataProduct>.<layer>.<name>` (for example `fbl.silver.player`). Versions are semantic (`1.0.0`); a breaking change needs a MAJOR bump.
The history of contract changes is in `docs/CONTRACTS_CHANGELOG.md`.

### 6.2 Anatomy (see `contracts/silver/fbl_silver_player.yaml`)

| Section | Meaning |
|---|---|
| `apiVersion, kind: DataContract, id, name, version, status (draft/active/deprecated), domain, dataProduct` | Identity. All of `apiVersion kind id version status schema dataProduct` are required. |
| `description: {purpose, limitations, usage}` | Human documentation. Also what the catalog and AI tools read. |
| `customProperties` | Project extensions: `layer` (source/silver/gold/semantic), `owner` (required), `dependsOn` (contract id or list), `alsoDependsOn`, `consumers`, `strictTypes` (semantic), `sourceSystem`. |
| `slaProperties` | `frequency`, `timeOfAvailability` (source), `freshness` (gold and semantic; semantic freshness is checked). |
| `schema[0]` | The one table: `name`, `physicalName` (`silver.fbl_player`), `physicalType` (`table`/`view`), `description`, object-level `customProperties` (`entity`; source: `landingFolder`, `fileName`, optional `format: jsonl`; gold: `reconcilesTo`, `reconcileMode`, `reconcileColumn`, `reconcileSilverColumn`, `transformSql`; semantic: `definition`, `dependsOn`, `consumers`). |
| `schema[0].properties[]` | Columns: `name`, `logicalType` (string, integer, number, boolean, date, timestamp), `physicalType`, `required`, `primaryKey`, `relationships` (`to: <table>.<col>`, `type: foreignKey`), `classification` (e.g. `personal`), column `customProperties` (`standardize: upper`, `kind: field|measure`, `exprHash`). |
| `schema[0].quality[]` | Rules. DQ rules are `type: custom`, `engine: fbl-dq-engine`, with `implementation: {rule_type, columns, expression, action}`. Source contracts use library metric `rowCount`. Semantic contracts use `engine: fbl-semantic-checks`. |

### 6.3 What each layer's contract controls

* **source**: the promise about the delivered file only: columns are present (all typed string) and file is not empty. Row validity is *not* promised.
* **silver**: drives the generated typed SELECT, standardisation, and silver rules with an action per rule.
* **gold**: drives schema conformance and audits. Every gold rule's action must be `fail`. A gold contract must say how it reconciles with silver (`reconcilesTo` for row count, or `reconcileMode: sum` with columns).
* **semantic**: interface (fields and measures exist, with types when `strictTypes` is true; it is currently `false`), `exprHash` meaning fingerprints, behaviour tests (`reconcile`, `expect`, `bounds`) and a freshness SLA.

### 6.4 What lint enforces (`python tools/contract_tool.py lint`)

Lint is the main safety net and runs at `sync`, at the `contracts` step and in tests. Examples (all in `src/lib/contracts.py`):
required keys, valid layer/status/semver, owner present, id shape `<product>.<layer>.<name>`, no duplicate property names or rule ids, known
`rule_type` and `action`, gold rules must be `fail`, rule columns must exist in the schema, **a required column needs a `not_null`/`no_nulls`
rule**, a primary key needs a unique rule, a foreignKey needs a `referential` rule (and the reverse), `dependsOn` must name a real contract and
source columns must exist there, source properties must be strings, source needs `landingFolder`, semantic needs a `definition` file whose
fields and measures match the contract, and **a changed formula (`exprHash`) fails until you bump the version and run `stamp`**.
It also validates `policy/dq_actions.yml`.

### 6.5 The registry

At the `contracts` step the runner writes contracts to `governance.data_contracts` (and `data_contracts_history` keyed by checksum). Stages read
the **registry in Databricks**, not Git, so what runs is exactly what was published. Views: `governance.v_contract_status`, `v_contract_failures`.

### 6.6 Contract tooling

| Command | Use |
|---|---|
| `python tools/contract_tool.py lint` | Validate everything. Expect `51 contracts, 0 errors` (3 warnings about missing freshness SLAs on Lahman semantic contracts). |
| `... plan [--product fbl]` | Print the execution plan. |
| `... typed-sql <entity> [--product tix]` | Print the generated silver SELECT. |
| `... stamp` | Refresh `exprHash` fingerprints after a deliberate metric-view change. |
| `... diff --git-ref origin/main` | Classify breaking changes against version bumps. |
| `... policy-diff --git-ref origin/main` | Same for `policy/dq_actions.yml`. |
| `... bundle` | Write `contracts_bundle.json`. |
| `... export-rules` | Regenerate `data/dq/dq_rules.csv` (legacy). |
| `... compare --mine DIR` | Compare your contracts to the reference set (lab use). |

TIX contracts are generated by `tools/build_tix_contracts.py` from `tools/tix_spec_ledger.py` and then hand-adjusted, according to project docs. Treat the
YAML as the source of truth and check `git diff` before regenerating, because regeneration may overwrite hand edits (I did not run the generator).

---

## 7. The data-quality engine, quarantine and the action policy

### 7.1 Rule types

From `src/lib/contracts.py` (valid in contracts) and `src/lib/dq_engine.py` (implementation):

| `rule_type` | A row violates when... |
|---|---|
| `not_null` | any listed column is NULL or blank |
| `allowed_values` | column value not in the list in `expression` (e.g. `'L','R','B'`) |
| `range` | column outside `expression` such as `60 AND 84` |
| `custom` | the SQL condition in `expression` is false (NULL is not a violation; NULLs belong to `not_null` so a problem is reported once) |
| `referential` | value not found in `schema.table.column` (parent table must already exist; the plan orders this) |
| `join_check` | cross-table condition: `expression = "<table>|<key>=<key>|<condition>"` (added for TIX) |
| `exact_duplicate` | identical copy of an earlier row (must use action `dedupe`) |
| `unique` | key repeats: later copies violate (first kept) |
| `unique_strict` | key repeats: *every* copy violates (conflicts need a human) |
| `standardized` | silver cleaning changed the value (e.g. `r` to `R`): logged, never rejected |
| `no_nulls` | gold guarantee: no NULL in any column except listed exclusions |
| `sql_audit` | gold only: a SQL file in `transforms/audits/` returns rows (each is a violation) |

(`dq_engine.RULE_TYPES` is the older list without `join_check` and `sql_audit`; the contract-driven path handles them in `contracts.py`, `dq_engine.py` and `gold.py`.)

### 7.2 Actions and what they do

| Action | Effect | Disposition in quarantine table |
|---|---|---|
| `dedupe` | extra exact copies removed | `auto_corrected` |
| `standardize` | corrected value kept, change logged | `auto_corrected` |
| `quarantine` | row removed from clean table, kept in `governance.dq_quarantine` | `rejected` |
| `warn` | row stays, violation logged | `warning` |
| `fail` | stage raises after logging, stopping the job | (gold audits use this) |

Strictness ladder: `warn < standardize < dedupe < quarantine < fail` in code (`STRICTNESS`); the policy file treats `warn < quarantine < fail`.

### 7.3 Where results go

* `governance.dq_rule_results`: one row per rule per run (violations, rows checked, action that ran).
* `governance.dq_table_stats`: rows in, deduped, standardized, warned, rejected, out per table.
* `governance.dq_quarantine`: rejected and auto-corrected rows with `payload`, `rule_ids`, `status` (`open`...).
* `governance.contract_results`: lint, publish, schema, interface, test and SLA results.
* `governance.pipeline_step_log`: status per step.
* Views: `v_dq_summary` (latest run), `v_dq_open_rejects`, `v_check_results` (all checks in one view with a `check_family` column), `v_check_summary`, `v_dq_overrides_latest`.

```sql
-- what happened in one run, by kind of check
SELECT check_family, checks, checks_with_findings, findings
FROM pipeline_mlb_dev.governance.v_check_summary WHERE run_id = '<run id>' ORDER BY check_family;
-- rows waiting to be fixed by the source owner
SELECT * FROM pipeline_mlb_dev.governance.v_dq_open_rejects;
```

(`docs/RUNBOOK.md` states these SQL snippets were not yet run in the workspace.)

### 7.4 Check families (RUNBOOK chapter 5b, confirmed in `v_check_results`)

`contract_lint`, `contract_registry`, `source_structure` (bronze), `schema_conformance`, `row_quality` (silver), `wap_audit` (gold), `semantic_interface/behaviour/service`,
`code_tests` (pytest gate, `governance.test_runs`), `post_run_verification` (`governance.run_verification`). The first group tests **data** each run; `code_tests`
test the **code** on fixed fixtures.

### 7.5 The action policy (`policy/dq_actions.yml`)

Contracts own rules; the policy only changes an *action* per environment. Rules (enforced by lint and again by the runner, `src/lib/policy.py`):

* Only existing silver rules whose action is `warn`, `quarantine` or `fail`.
* Every override needs `reason` and `approved_by`; a *downgrade* (lets more bad data through) also needs `expires` (YYYY-MM-DD). After that date the runner ignores it.
* A downgrade is a breaking change: MAJOR bump of the file's `version`. Any change at all needs a version change.
* Applied only when the run has `--env dev|staging|prod`. No `--env` means no overrides.
* Audit trail: Git, `governance.dq_policy_history`, `governance.dq_action_overrides` (status `applied` or `expired_ignored`).

Today the file contains no overrides.

---

## 8. Write-audit-publish (gold) and semantic checks

### 8.1 WAP in detail (`lakehouse/stages/gold.py`)

1. Run the transform SQL, write to `gold_stage.<table>` (overwrite).
2. Gold rules (`not_null`, `no_nulls`, `unique`, `referential`, `sql_audit`...) are applied in assert mode. `referential` rules are rewritten to point at **staged** parents, so gold-from-gold reads this run's data, not last run's.
3. Reconciliation `GLD-RECON`: row count equals the silver table named in `reconcilesTo`, or (`reconcileMode: sum`) a column total still agrees.
4. SQL audits from `transforms/audits/` must return zero rows.
5. Schema conformance of the staged table to the gold contract.
6. `gold-publish` checks all of this run's gold results for the product first (all-or-nothing verdict), then copies each staged table to `gold`.

### 8.2 What WAP cannot see (`tests/test_bypass_attempts.py`, RUNBOOK 5c)

An audit catches only what it describes. Wrong values with the right shape (`hr + 1`) pass every audit; gold is audited against silver, so wrong silver produces agreeing gold. Two risks are open and pinned as expected-failure tests: a staging table changed between audit and publish is published as-is, and a crash mid-publish can leave gold as a mix of two runs. Mitigations: golden numbers on fixed input, the rule-inventory test, `verify`.

### 8.3 Semantic stage

Creates the metric view from `definitions/<file>.sql` (skipped in `--local-mode`), then runs the semantic contract: interface; `exprHash` meaning; `reconcile` (view versus a `compare_sql` over gold with a tolerance), `expect` (golden values), `bounds`; freshness SLA. `strictTypes: false` is deliberate because `MEASURE()` return types were not verified in a workspace.

---

## 9. Governance: comments, tags, grants, certification

Two mechanisms exist, for the two routes.

### 9.1 Runner route (FBL and TIX)

* **Documentation as comments**: contract `description`s and column descriptions are the source. (I did not find code in the runner that copies them into UC `COMMENT`s; the SQL comment files are notebook-route only. Confirm before promising this to consumers.)
* **Tags and comments on tables**: `python tools/catalog_tool.py tags-sql --catalog <c>` prints SQL; `tags-apply --catalog <c>` runs it inside Databricks (`run_tool.py catalog ... tags-apply`). Works on Free Edition. Governed tags must already exist.
* **Governance tables** record every check (section 7.3), the registry of contract versions and the policy history.

### 9.2 Notebook route (Lahman), `sql/governance/` run by `07_governance.py`

| File | What it does |
|---|---|
| `10_comments.sql` | Column and table comments (read by analysts and Genie). |
| `20_tags.sql` | `ALTER TABLE ... SET TAGS ('layer', 'domain', 'owner_team')`. |
| `30_grants.sql` | Grants `USE CATALOG` and `SELECT` on the **semantic schema only** to `{{analyst_group}}`. Skipped when the `analyst_group` variable is blank. Always grant to groups. |
| `40_certification.sql` | `SET TAG ON TABLE ... system.certification_status = certified` for gold tables. Needs `ASSIGN` on that governed tag. Runs only when `apply_certification` is `true` (the prod target sets it). The file comments say to certify metric views in Catalog Explorer if `SET TAG ON VIEW` is rejected. |
| (notebook) | Loads `data/glossary/glossary_terms.csv` into `<catalog>.governance.business_glossary` (also the Ardoq source). |

Design principle: analysts get `semantic` only; gold/silver/bronze stay with engineers. `prod` in `databricks.yml` sets `analyst_group: ""`, so **grants are skipped in prod until you set a real group**. Prod `run_as` is commented out; set a service principal before relying on prod.

---

## 10. The business catalog and Ardoq sync

### 10.1 Catalog as code (`catalog/`, `tools/catalog_tool.py`)

* `domains.yml`: 5 domains and 4 subdomains, each tied to a governed tag key, with business and technical owners (names, not IDs).
* `pages/<domain>/*.yml` (23 glossary pages): `page, domain, title, synonyms, description, owner, state (draft/published), related_assets, body` (markdown).
* `products/*.yml` (3: `fbl-league-stats`, `tix-ticket-sales`, `tix-customer-engagement`): `kind: DataProduct`, contracts per artifact version, team, support channel, consumers.
* `principals.example.yml`: copy to `principals.yml` (git-ignored, not synced) and map owner names to Databricks numeric principal IDs.

Commands:

```bash
python tools/catalog_tool.py lint [--strict]          # YAML checks + cross-check against contracts
python tools/catalog_tool.py render --out docs/glossary   # Markdown glossary + product catalog + catalog.json
python tools/catalog_tool.py tags-sql --catalog pipeline_mlb_dev
python tools/catalog_tool.py publish                  # DRY RUN: what would go to Databricks Domains/Pages APIs
python tools/catalog_tool.py publish --apply          # real call (needs DATABRICKS_HOST and DATABRICKS_TOKEN env vars)
```

`publish` follows the documented Domains/Pages Beta APIs but **has never been run against a real workspace**; pages and domains are account-level features. Do not run `--apply` until you have read the dry run and confirmed a Discover page exists. Order: tags, then one domain, then pages, then products.

**Current inconsistency**: pages and products reference `tix.semantic.mv_sales`, `mv_installments`, `mv_engagement` and a `tix.gold.ticket_current_owner` contract, none of which exist. `catalog_tool.py lint` is therefore expected to flag them (`docs/ci_example/ci.yml` says as much). Either create those contracts and metric views (section 15.3) or soften the references.

### 10.2 Ardoq sync (`ardoq/`)

`sync_to_ardoq.py` pushes Unity Catalog assets into Ardoq through its transactional Batch API (upsert by `[rootWorkspace, name]`, so reruns do not duplicate):

* Catalog, schema, table and metric view components.
* Lineage as "feeds" references, from `system.access.table_lineage`.
* Glossary terms as "defines" references, **read from `<catalog>.governance.business_glossary`**, which only the notebook route's governance step (CSV in `data/glossary/`) creates. The YAML catalog pages are not what Ardoq reads.
* Setup: model the types once in Ardoq (see `ardoq/readme.md`), copy `config.example.yml` to `config.yml` (git-ignored, fill the type and reference IDs), set env var `ARDOQ_API_TOKEN` (plus Databricks credentials) and pass `--warehouse-id` or set `DATABRICKS_WAREHOUSE_ID`.

```bash
python ardoq/sync_to_ardoq.py --sample --dry-run                      # offline; writes ardoq/last_payload.json
python ardoq/sync_to_ardoq.py --catalog <c> --warehouse-id <id> --dry-run   # real metadata, nothing sent
python ardoq/sync_to_ardoq.py --catalog <c> --warehouse-id <id>             # real sync
```

`--catalog` defaults to `mlb_prod`. `prune` is off by default. The readme says CI runs it after a prod deploy, but no CI exists in the repo. Never put the token in a file.

---

## 11. The Streamlit app (`app/`)

A read-only **Databricks App** called "Ticket analytics": four tabs (Sales, Installments, Visitors, Models) built with Streamlit and Altair.

* All SQL lives in `app/data.py` (`QUERIES`: earnings by sale type, closed sales by plan length, be-backs, conversion by price drop, identity methods, top propensity, sales by week/category, model runs). It reads **gold and `ml`/`governance.ml_model_runs` tables, not metric views**, through a SQL warehouse (`databricks-sql-connector`).
* Config via environment: `TIX_CATALOG` (default `pipeline_mlb_dev`), `DATABRICKS_WAREHOUSE_ID` (in `app.yaml` it comes from an app resource named `sql-warehouse`). Inside a Databricks App the platform supplies the host and credentials. Locally you must provide equivalent Databricks SDK auth yourself (for example a personal access token in the environment); never commit it.
* `TIX_DEMO=1` renders invented data (`app/demo.py`) so you can check the layout with no warehouse.
* A failed panel shows a warning naming the query instead of crashing.
* Run locally: `cd app; pip install -r requirements.txt; TIX_DEMO=1 streamlit run app.py` (PowerShell: `$env:TIX_DEMO="1"; streamlit run app.py`).
* Deploy: create a Databricks App from the synced `app/` folder (`deploy/sync.yml` copies it to the Volume `app/`), attach a SQL warehouse resource with key `sql-warehouse`, grant the app's service principal read on the gold, `ml` and `governance` tables it queries.
* Status: the author's own comments say the app has **not been run inside a workspace**. Its unit tests (`tests/test_app_data.py`, `tests/test_app_visual.py`) run against the demo data; the visual test is skipped unless `streamlit` is installed.
* Note the app expects `ml.purchase_propensity_scores` and `governance.ml_model_runs`; these exist only after `train_models.py` has run.

---

## 12. Setup, configuration, deployment and running

### 12.1 Prerequisites

| Need | For | Notes |
|---|---|---|
| Python 3.10+ (3.11 recommended) and `pip install pytest pyyaml` | contract tooling, Tier A tests | `python -m pytest`, not bare `pytest`, on Windows. |
| Python 3.8-3.12 plus Java 17 and `pyspark==3.5.1` | local Spark runs (Tier B) | PySpark 3.5 does not support Python 3.14. Use Conda, WSL2, Codespaces or Docker (RUNBOOK 2.2). |
| Databricks workspace with Unity Catalog and serverless compute | real runs | Free Edition limits are noted in places (e.g. `CREATE CATALOG`, Domains/Pages). |
| Databricks CLI (recent), `databricks auth login --host <url>` | bundle deploy | Auth is not stored in the repo. |
| Ardoq account and API token | Ardoq sync | optional |

### 12.2 Names and locations to know

| Thing | Value |
|---|---|
| Catalog for the script-runner route | `pipeline_mlb_dev` (documented project value; the bundle default variable is `mlb_dev`, so the two differ unless you override) |
| Runtime Volume | `/Volumes/pipeline_mlb_dev/governance/pipeline` (`deploy/sync.yml` `dest_root`) |
| Landing Volume | `/Volumes/<catalog>/bronze/landing` (`--data-root`); FBL files under `fbl/<teams|players|batting>/`, TIX under `tix/<entity folder>/` |
| Reports | `<data-root>/reports/pipeline_report_<run_id>.html` |
| Schemas | bronze, silver, gold, gold_stage, semantic, governance (created by `setup`); `ml` is created by model training |

The runtime reads the **Volume copy**, not Git. `VERSION.json` in the Volume says exactly which code ran.

### 12.3 Local, no Databricks (first thing to do)

```powershell
cd pipeline
python -m pip install pytest pyyaml
python tools/contract_tool.py lint          # expect: 51 contracts, 0 errors
python tools/contract_tool.py plan          # execution plan for FBL
python -m pytest -m "not spark"             # fast tier; expect 53 passed (some skipped: no pyspark/streamlit)
```

Optional, with a Spark-capable environment (Python 3.11, Java 17, `pip install -r requirements-dev.txt`):

```bash
python -m pytest -m "spark and not slow"    # about 6 minutes per the RUNBOOK
python -m pytest -m slow                    # full TIX pipeline, about 3 minutes
```

Running the runner locally (needs pyspark; the runner imports it even for `--plan-only`):

```bash
python run_pipeline.py --catalog mlb_dev --pipeline-root . --data-root <folder with fbl/...> --plan-only true
```

For real local execution the tests use `--local-mode` (no `USE CATALOG`, no metric view creation) with open-source Spark; read `tests/helpers.py` and `tests/test_fbl_pipeline.py` for the exact invocation pattern.

### 12.4 Databricks: script-runner route (FBL and TIX)

1. **Create objects** (once): catalog (or reuse `pipeline_mlb_dev`), schema `governance`, Volume `governance.pipeline`, schema `bronze` with Volume `landing`. Lab 0 in `docs/script_runner_handbook_md/03_lab0.md` has the exact steps; `sql/01_setup_catalog.sql` at repo root is a one-off for the catalog and schemas.
2. **Sync code to the Volume** (the "deploy" for this route):
   ```bash
   python tools/sync_to_volume.py --dry-run     # must not print STOPPED; healthy = 51 contracts, 0 lint errors
   python tools/sync_to_volume.py               # needs write access to the Volume (run on a laptop with mounted access, or as a Databricks job task)
   python tools/sync_to_volume.py --verify      # exit 1 if the Volume differs from the repo
   ```
   It lints first (nothing is copied on lint errors), compares by hash, honours `prune: true` per entry in `deploy/sync.yml`, rebuilds `code/lakehouse.zip`, and writes `VERSION.json` last. `integrity.py` refuses a checkout that is missing stage files or required sync entries. Hand edits in a pruned Volume folder are deleted by the next sync.
   `deploy/sync.yml` copies: launchers, `contracts` (prune), `transforms/gold`, `transforms/audits`, metric view SQL flattened to `definitions/`, `policy`, `tests`, `catalog` (not `principals.yml`), `app`, `tools`, `src`, `sql`, `data`.
   Alternative for hand upload: `python tools/build_runner_kit.py`, then follow `dist/runner_kit/UPLOAD_MAP.md`.
3. **Put data in landing**: FBL files from `data/fbl/` into `/Volumes/<catalog>/bronze/landing/fbl/<folder>/`. For TIX, generate and deliver inside Databricks with the tool launcher:
   ```
   run_tool.py --code-dir <Volume>/code generate --out /Volumes/<cat>/bronze/landing/tix_generated --seed 7 --batches 6
   run_tool.py --code-dir <Volume>/code check    /Volumes/<cat>/bronze/landing/tix_generated
   run_tool.py --code-dir <Volume>/code stage    --src .../tix_generated --dst .../tix --through 3     # --reset truncates --dst
   ```
   `generate` and `stage --reset` truncate. TIX has to be run together with FBL (`--product fbl,tix`) because of the cross-product dependency.
4. **Create the Job** in the UI: a *Python script* task, script path `<Volume>/run_pipeline.py`, serverless compute, parameters such as:
   ```
   ["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code",
    "--catalog","pipeline_mlb_dev",
    "--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline",
    "--data-root","/Volumes/pipeline_mlb_dev/bronze/landing",
    "--product","fbl,tix","--env","dev","--run-id","{{job.run_id}}"]
   ```
   `--code-dir` is required because Databricks executes script tasks without `__file__`. Use plain `/Volumes/...` paths, never `dbfs:/`.
5. **Run, then read the result** in `governance.v_dq_summary`, `v_dq_open_rejects`, `v_contract_failures`, `pipeline_step_log` and the HTML report. A failed final status with "KICK BACK" is the expected outcome for the FBL fixture.
6. **After the pipeline**: `run_tool.py ... train --catalog <c>` (models), `run_tool.py ... catalog --catalog-dir <Volume>/catalog --contracts <Volume>/contracts tags-apply --catalog <c>`, and `verify` (below).

Runner flags (`lakehouse/runner.py`, `lakehouse/cli.py`): `--catalog --pipeline-root --data-root` (required), `--product fbl|fbl,tix|all`, `--stages bronze,silver,gold,semantic`, `--entities`, `--steps silver:team,gold-publish`, `--failure-policy stop|isolate`, `--fail-on-rejects true|false`, `--env dev|staging|prod`, `--require-tested`, `--run-id`, `--plan-only`, `--local-mode`, and directory overrides (`--contracts-dir`, `--transforms-dir`, `--definitions-dir`, `--landing-dir`, `--policy-file`).
Use `--fail-on-rejects false` only for fixture runs.

Recommended Job shape from the RUNBOOK (a design, marked unverified there): `sync_to_volume -> lakehouse_tests -> generate -> check -> deliver -> pipeline -> { tag, train_model, verify }`, so a failing test blocks everything downstream.

### 12.5 Databricks: bundle route (notebook jobs)

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run mlb_medallion   -t dev      # Lahman medallion (needs data/lahman, missing; see section 17)
databricks bundle run fbl_dq_pipeline -t dev      # generated FBL notebook, 7 tasks
```

Bundle variables: `catalog` (dev `mlb_dev`, staging `mlb_stg`, prod `mlb_prod`), `analyst_group`, `apply_certification`. `dev` is `mode: development` (resources prefixed per user); `staging` and `prod` are `mode: production` under `/Workspace/Shared/.bundle/mlb_lakehouse/<target>`. Authentication is never in the repo: `databricks auth login` locally, or `DATABRICKS_HOST` / `DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` environment variables in CI. Uncomment `email_notifications` in the FBL job to get failure emails.

The notebook job `fbl_dq_pipeline` runs `fbl_dq_pipeline.py` seven times with different `stage` values; the final `report_and_notify` task has `run_if: ALL_DONE`. If you change `src/lib/*.py` or contracts, rebuild the generated notebook with `python tools/build_fbl_notebook.py`.

### 12.6 CI/CD

The README describes `ci.yml`/`deploy.yml` workflows, GitHub environments and secrets, but **there is no `.github/` directory**. A inert example is `docs/ci_example/ci.yml` (copy to `.github/workflows/ci.yml` to activate). If you build CI, secret names the README expects are `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`, `ARDOQ_API_TOKEN` (names only; store values in your CI secret store).

### 12.7 Delivery convention (from `docs/PROJECT_CHANGES.md`)

The original author delivers updates as one whole-repo zip plus a change-log entry and tells you never to apply single files. If you are now using normal Git, ignore this; just keep `deploy/sync.yml` intact because an old overwrite once dropped a required folder.

---

## 13. Tests

### 13.1 Tiers

| Tier | Marker | Needs | Where |
|---|---|---|---|
| A | none (`-m "not spark"`) | Python, pytest, pyyaml | every change, laptop |
| B | `spark` (`slow` for the full TIX run) | pyspark (+Java) | Databricks after a sync, or locally |
| C | `databricks` | a real scratch catalog | design only, not built |

Markers are strict (`--strict-markers`): only `spark`, `slow`, `databricks` are valid.

### 13.2 What exists (`tests/`)

| File | Guards |
|---|---|
| `test_plan.py` | derived step order, dependencies, step counts (update `EXPECTED_STEPS` when you add/remove a contract) |
| `test_policy.py`, `test_policy_spark.py`, `test_runner_policy.py` | action policy rules, application and runner behaviour |
| `test_rule_inventory.py` + `golden/rule_inventory.json` | pins the 150 rules so deleting one is a visible change |
| `test_repo_integrity.py` | stage files present, `lib` and `lakehouse` from the same artifact, sync config complete |
| `test_tier_a_cli.py` | lint exits 0, `--plan-only` prints 53 lines for `fbl,tix` |
| `test_check_families.py` | check-family classification in governance views |
| `test_fbl_pipeline.py`, `test_tix_pipeline.py` | full local pipeline against golden numbers; WAP drill |
| `test_bypass_attempts.py` | ways to bypass audits (two open risks as expected-failure) |
| `test_verify_run.py` | post-run verification |
| `test_tier_b_spark.py` | Spark smoke tests |
| `test_app_data.py`, `test_app_visual.py` | app queries and layout (repo only) |

My run on a Windows laptop with Python 3.14, no pyspark and no streamlit: `53 passed, 8 skipped, 4 deselected`. A skip is not a pass: use `-ra` to read the reasons.

### 13.3 Tests inside Databricks (Tier B)

Create a Job with one Python script task running `run_tool.py`:

```
["--code-dir","/Volumes/pipeline_mlb_dev/governance/pipeline/code",
 "test","--pipeline-root","/Volumes/pipeline_mlb_dev/governance/pipeline",
 "-m","spark","--min-passed","13","--catalog","pipeline_mlb_dev","--run-id","{{job.run_id}}"]
```

Add environment dependencies `pytest` and `pyyaml`. `--min-passed` stops an all-skipped run looking green. `--catalog` and `--run-id` record the result in `governance.test_runs`. Tests that drop schemas refuse to run unless Spark is a local master, so most pipeline tests skip in Databricks by design. First proof run: add `"-k","test_spark_session_works"`.
RUNBOOK status: 10 passed, 4 skipped on 2026-11-25 in a workspace; the 3 newer tests were verified in a simulated Volume layout.

### 13.4 Golden numbers

Change them only on purpose: understand why the result moved, bump the contract version and changelog, run `LAKEHOUSE_UPDATE_GOLDEN=1 python -m pytest tests/test_fbl_pipeline.py` (and `tests/test_tix_pipeline.py -m slow`, or `tests/test_rule_inventory.py` for rule counts), read `git diff tests/golden/`, and get a reviewer.

### 13.5 Post-run verification

`run_tool.py ... verify --catalog C --pipeline-root R --run-id ID --product fbl,tix [--fixture seed7]`. Generic checks always run (step log exists, published gold non-empty, no gold published by a run whose audit failed, the code had a passing test run). `--fixture seed7` compares with `golden.json` and is valid only for the shipped FBL files plus the seed-7 TIX generator. Give the task `Run if: All done`.

---

## 14. Troubleshooting

Most are from `docs/RUNBOOK.md` section 11, cross-checked with the code.

| Symptom | Likely cause and fix |
|---|---|
| `NameError: __file__` | Script tasks `exec` the file. Pass `--code-dir <.../code>`. |
| Task failed though script succeeded | `sys.exit(0)` counts as failure in a script task. The launchers already exit only on non-zero. |
| Run ends in failure with `KICK BACK: ...` | Working as designed: rows were rejected or a contract/rule failed. Read the report and `v_dq_open_rejects`. For fixture runs only, `--fail-on-rejects false`. |
| `cannot find the pipeline code` / `cannot find lakehouse.zip` | Wrong `--code-dir`, or nothing synced. Sync, then check `<Volume>/code/lakehouse.zip` exists. |
| `StageFailure: landing folder not found: ...` | Data not delivered, or the folder name differs from the contract's `landingFolder`. |
| `StageFailure: refusing to publish: this run's gold audit did not pass` | Designed behaviour. The named rule or contract check tells you what failed. Fix transform or data. Published gold keeps its last good version. |
| `ModuleNotFoundError: pyspark` | The runner imports pyspark at module level even for `--plan-only`. Use `contract_tool.py plan` for a Spark-free plan. |
| `Unknown pytest.mark.spark` / unknown marker | `pytest.ini` not read (in git it must be lowercase `pytest.ini`) or marker not registered. |
| `pytest` not recognised (Windows) | Use `python -m pytest`. |
| `No module named 'data'` in Databricks pytest | App tests collected without `app/`; `conftest.py` ignores them when `app/` is absent. Do the same for any repo-only test. |
| `cannot import name 'test_log' from 'lib'` | Stale synced `src/lib` shadowing the zip; make sure `deploy/sync.yml` still has the `src` entry and re-sync. |
| `ImportError: cannot import name 'bronze'` (or silver, semantic, report) | A stage file is missing from `lakehouse/stages/` or from the zip. Restore from git. |
| `STOPPED: this checkout is incomplete or inconsistent` (sync) | `lib/integrity.py` found a missing stage file, a `sync.yml` missing a required folder, or an incomplete zip. The lines above name it. |
| Sync prints lint errors and copies nothing | By design. Fix the named contract/policy error. |
| Zip in the Volume lacks something in `main` | The sync task is reading another branch or an un-pulled Git folder. Check the task's Source. |
| `policy error` at setup | `policy/dq_actions.yml` failed validation; the message names the rule. |
| Policy override ignored | Task not started with `--env`, override expired (`expired_ignored` in `dq_action_overrides`), or env list mismatch. |
| `verify` fails a `fixture_*` check | Input is not the fixture (default seed 7? shipped FBL files?) or results moved. Never use `--fixture` on live data. |
| `--require-tested: no passing test run is recorded` | Tests task ran without `--catalog`, or the code was synced after tests ran. |
| `governance.test_runs` empty | Tests task lacked `--catalog`. |
| Plan test fails on step count | You added/removed a contract. Update `EXPECTED_STEPS` in `tests/test_plan.py` and the key-numbers table on purpose. |
| Lint: "definition changed (hash ...)" | You edited a metric view formula. Bump the semantic contract version, run `contract_tool.py stamp`. |
| `{{catalog}}` flagged in the SQL editor | Use `python tools/render_sql.py --catalog <name>` and paste from `rendered/<name>/`. |
| `CREATE CATALOG` blocked | Create the catalog once in Catalog Explorer, then rerun. |
| Local Spark: `DeltaCatalog` plugin missing / Hive table errors | Local tests default to plain Spark; set `LAKEHOUSE_TEST_DELTA=1` only with internet. `tests/conftest.py` sets `spark.sql.legacy.createHiveTableByDefault=false`. |
| `tix` run fails dependency | `tix.silver.participant` depends on `fbl.silver.team`: run `--product fbl,tix`. |
| App panel says "Could not load <query>" | Missing table (pipeline or `train_models.py` not run), wrong `TIX_CATALOG`, no warehouse resource, or no `SELECT` grant for the app's service principal. |

---

## 15. Common tasks

Golden rule: **prefer editing contracts and transform SQL over changing the runner**. After any contract edit run `lint` and `plan`, bump `version` when behaviour changes (MAJOR if breaking), sync, run the Job.

### 15.1 Add a new table (an FBL-style example: a `stadium` entity)

1. **Data**: add the file under the product's landing folder, e.g. `<landing>/fbl/stadiums/stadiums.csv`, and to `data/fbl/` if it should ship with the repo.
2. **Source contract** `contracts/source/fbl_source_stadium.yaml`: copy `fbl_source_team.yaml`. Set `id: fbl.source.stadium`, `physicalName: bronze.fbl_stadium`, `entity: stadium`, `landingFolder: stadiums`, `fileName`, every column as `STRING` with `required` as promised, and the `rowCount > 0` library metric.
3. **Silver contract** `contracts/silver/fbl_silver_stadium.yaml`: `dependsOn: fbl.source.stadium`, `physicalName: silver.fbl_stadium`, typed columns (`logicalType`/`physicalType`), `standardize` properties where needed, a primary key, foreignKey `relationships` if it points at another table, and `quality` rules. Lint requires a `not_null` rule per required column, a `unique` rule for the key, and a `referential` rule per foreignKey.
4. **Gold contract** `contracts/gold/fbl_gold_dim_stadium.yaml`: `dependsOn: fbl.silver.stadium`, `physicalName: gold.fbl_dim_stadium`, `entity: dim_stadium`, `reconcilesTo: silver.fbl_stadium`, rules `no_nulls`/`unique`/etc. all with action `fail`.
5. **Transform** `transforms/gold/dim_stadium.sql`: one `SELECT` from `silver.fbl_stadium` (use `coalesce(col, 'None')` for optional text so gold has no NULLs). Gold-from-gold reads `gold_stage.*`, not `gold.*`.
6. **Check**: `python tools/contract_tool.py lint`, `plan` (the new bronze, silver, gold steps appear), `typed-sql stadium` (inspect generated SQL).
7. **Tests**: `python -m pytest -m "not spark"`. `test_plan.py` and `test_rule_inventory.py` will fail until you update expected counts and `golden/rule_inventory.json` on purpose (`LAKEHOUSE_UPDATE_GOLDEN=1`). Update the key-numbers table in the RUNBOOK.
8. **Catalog**: add a domain/page/product reference if consumers need it, then `catalog_tool.py lint`.
9. **Ship**: commit, `sync_to_volume.py --dry-run`, sync, run the Job, read the report.

For TIX, contracts come from `tools/tix_spec_ledger.py` + `tools/build_tix_contracts.py`; extend the spec, regenerate into a clean branch, and review the diff before keeping hand-edited files.

### 15.2 Add a DQ rule

1. Open the silver (row decision) or gold (publish gate) contract and add an entry to `schema[0].quality`:
   ```yaml
   - name: PLR-012                       # unique across ALL contracts; prefix names the table
     type: custom
     engine: fbl-dq-engine
     dimension: validity
     severity: error
     description: Jersey number is between 0 and 99
     implementation:
       rule_type: range
       columns: jersey_no
       expression: 0 AND 99
       action: quarantine                # silver: dedupe|standardize|quarantine|warn|fail ; gold: must be fail
   ```
   Check an existing rule in the same file for the exact `dimension`/`severity` values used. (`PLR-012` is only an example id; confirm it is free.)
2. Cross-table or neighbour-row checks: use `join_check` (`"table|key=key|condition"`) or, for gold, a `sql_audit` whose SQL file lives in `transforms/audits/` and returns violating rows.
3. Bump the contract `version` (MINOR for a new rule; MAJOR if it is stricter in a way that breaks consumers, per `contract_tool.py diff`). Add a line to `docs/CONTRACTS_CHANGELOG.md`.
4. `lint`, then `python -m pytest -m "not spark"`; update `tests/golden/rule_inventory.json` with `LAKEHOUSE_UPDATE_GOLDEN=1 python -m pytest tests/test_rule_inventory.py`.
5. Quarantine changes move the answer key. Re-run the FBL tests and update golden numbers only after you understand the movement. If you want a rule to behave differently only in dev, use `policy/dq_actions.yml` (section 7.5) instead of editing the contract.
6. Optional: `python tools/contract_tool.py export-rules` to refresh the legacy CSV.

### 15.3 Add a metric view

1. **Definition SQL**: put a file in `sql/fbl/metric_views/` (FBL/TIX) or `sql/metric_views/` (Lahman), modelled on `mv_fbl_batting.sql`: `CREATE OR REPLACE VIEW {{catalog}}.semantic.<name> WITH METRICS LANGUAGE YAML AS $$ ... $$;` with `version: 1.1`, `source`, `joins` (use `rely: at_most_one_match`), `fields` and `measures`. Compute ratios from summed components; document non-additive measures.
2. **Semantic contract** `contracts/semantic/<product>_semantic_<name>.yaml` (or `contracts/tix/semantic/`): `physicalName: semantic.<name>`, `physicalType: view`, `definition: <path to the SQL>`, `dependsOn` gold tables, one property per field and measure with `customProperties.kind: field|measure`, plus tests in `quality` using `engine: fbl-semantic-checks`: `reconcile` (with `compare_sql` over gold and a tolerance), `bounds`, or `expect`. Add a `freshness` SLA.
3. Run `python tools/contract_tool.py stamp` to fill each `exprHash`, then `lint`. Any later formula edit fails lint until you bump the version and re-stamp.
4. Sync (metric view SQL is flattened into `definitions/` by file name, so names must be unique across both folders), run. The semantic step runs after `gold-publish`.
5. Query: `SELECT dim, MEASURE(measure) FROM <catalog>.semantic.<name> GROUP BY dim`. Add glossary pages and product references in `catalog/` and, for analysts, grant `SELECT` on the semantic schema (section 9).
6. For TIX specifically, this closes the known gap in section 17: create `mv_sales`, `mv_installments`, `mv_engagement` and a `tix.gold.ticket_current_owner` contract to match the catalog, then point the app at them.

### 15.4 Other recurring jobs

* **Change what a rule does in dev only**: edit `policy/dq_actions.yml`, bump version, `policy-diff`, run with `--env dev`.
* **Re-run part of the plan**: `--stages silver,gold` or `--steps silver:team,gold-publish`, with `--entities`.
* **Tag tables after a run**: `run_tool.py ... catalog ... tags-apply --catalog <c>`.
* **Regenerate TIX data**: `generate` then `check` then `stage --reset`.
* **Retrain models**: `run_tool.py ... train --catalog <c>` (after a pipeline run, because it reads gold feature tables).

---

## 16. Where to go next

Existing docs (verify against code; see section 17):

| Read | When |
|---|---|
| `docs/RUNBOOK.md` | Operating the script runner end to end; test tiers, check families, bypass analysis, policy, troubleshooting. The most current document. |
| `docs/PROJECT_CONTEXT.md` | Dense summary written for an AI project context; has a dated known-gaps list (2026-11-25). |
| `docs/script_runner_handbook_md/` (`00_kit` to `08_further_ref`) and `docs/Script_Runner_Lab_Handbook.pdf` | Hands-on labs: build the pipeline one entity at a time, with "break it on purpose" drills. Best for onboarding. |
| `docs/DATA_CONTRACTS.md`, `docs/CONTRACTS_CHANGELOG.md` | Contract anatomy and history. |
| `docs/DQ_PIPELINE.md`, `docs/DQ_ANSWER_KEY.md` | The FBL quality design and the planted-errors answer key. |
| `docs/EXERCISES.md`, `docs/PYSPARK_STARTER.md`, `docs/MANUAL_MODE.md` | Lahman-era labs, PySpark add-ons, no-CLI manual mode. |
| `docs/PROJECT_CHANGES.md` | Update log (newest first). |
| `ardoq/readme.md` | Ardoq metamodel and sync. |

Suggested first week: (1) run lint, plan and the fast tests; (2) read this handbook's sections 4 to 8; (3) skim `contracts/silver/fbl_silver_player.yaml` and `contracts/gold/fbl_gold_dim_team.yaml` with `transforms/gold/dim_team.sql`; (4) do Lab 0 to 3 of the lab handbook in a sandbox catalog; (5) read `lakehouse/runner.py` and `lakehouse/stages/gold.py` (about 330 lines together).

Open work the project itself lists (RUNBOOK 12, PROJECT_CONTEXT 13): TIX semantic contracts and metric views, CI workflows, incremental/MERGE loads, alerting on job failure, fixing the two open publish risks, running catalog `publish` for real, validating contracts with an ODCS tool then turning on `strictTypes`, and removing tracked `__pycache__`.

---

## 17. Discrepancies between the docs and the code, and known gaps

Found while verifying. "Code wins" in this handbook.

1. **README is Lahman-era and partly stale.** It references `data/lahman/`, `.github/workflows/ci.yml` and `deploy.yml`, `tests/local_pipeline_check.py`, `student/contracts/`, `tests/check_runner.py`: none exist in the repo. Its quick start (`python tests/local_pipeline_check.py`) fails. It also says the project builds catalog `mlb_dev`, while docs and sync config use `pipeline_mlb_dev`.
2. **`data/lahman/` is absent**, so `src/notebooks/01_land_files.py` (and the `mlb_medallion` job, `docs/MANUAL_MODE.md`, `docs/EXERCISES.md`) cannot run from this checkout. The data is CC BY-SA 3.0 and must be downloaded separately (the README's `data/lahman/ATTRIBUTION.md` is also absent).
3. **No CI exists.** Docs describe workflows (README, `ardoq/readme.md`, `PROJECT_CONTEXT`); only the inert `docs/ci_example/ci.yml` is present, and it notes `catalog_tool.py lint` will fail.
4. **Catalog references nonexistent assets.** Pages and products cite `tix.semantic.mv_sales`, `mv_installments`, `mv_engagement` and `tix.gold.ticket_current_owner`; there is no `contracts/tix/semantic/` and no such metric view SQL.
5. **Bundle does not deploy the primary route.** `databricks.yml` includes only notebook jobs; the script-runner Job is not defined as code. The RUNBOOK mentions a UI-built `tix-platform` Job.
6. **Catalog name mismatch**: bundle default `mlb_dev`; sync config, app, and runbook use `pipeline_mlb_dev`.
7. **`docs/PROJECT_CONTEXT.md` section 8 says `tests/test_app_*.py` are "the only tests currently in the repo"** and section 12 lists the test suite as missing. That is out of date: 14 test files (plus golden fixtures) exist and 53 Tier A tests pass.
8. **`docs/PROJECT_CONTEXT.md` names `platform-v3` as the working branch.** The checkout analysed here is on `main`.
9. **README's file list for `tests/`** names files that are not in the present suite (see item 1).
10. **`ardoq/readme.md` and `sync_to_ardoq.py`** read glossary terms from `governance.business_glossary`, which only the Lahman notebook route's `07_governance.py` writes (from the CSV). The YAML catalog pages are not the Ardoq source, and the runner route never creates that table.
11. **`ardoq/readme.md` mentions `governance.dq_results`** (the notebook-route table). The runner route writes `dq_rule_results` instead.
12. **`dq_engine.RULE_TYPES` omits `join_check` and `sql_audit`**, which `contracts.RULE_TYPES` and the stages support. Only the legacy CSV validator uses the shorter list, so it is harmless but confusing.
13. **Counts agree**: RUNBOOK's 51 contracts, 41 FBL rules and 150 total rules match `lint` and the contract files today.
14. **Governance SQL (`sql/governance/*.sql`) targets Lahman tables only** (`silver.player`, `gold.dim_player`...). Nothing in the runner route applies comments, grants or certification for FBL/TIX tables; only `catalog_tool.py tags-sql/tags-apply` tags them. I did not find code that copies contract descriptions into UC comments.
15. **`__pycache__/*.pyc` files under `src/lib/__pycache__/` are tracked in git** even though `.gitignore` lists them.
16. **Python 3.14 caveat**: the docs say PySpark 3.5 needs Python 3.8 to 3.12; consistent with this machine, where Tier A passes and all Spark tests skip.
17. **`data/RUNBOOK.md`** is a tiny stray file next to the data; the real runbook is `docs/RUNBOOK.md`. The repo root `notebooks/` and `sql/` folders are one-offs outside `pipeline/`.
18. **Unverified in a workspace (author's own list)**: `CREATE VIEW ... WITH METRICS` and real `MEASURE()` return types, reading Volume bundles, `tags-apply`, domain/page publish, the app inside a workspace, the new governance tables and policy layer on a real run, the `verify` task, `--require-tested`, and ODCS validation. Treat these as hypotheses until run.
19. **Design gaps**: whole-file reads every run (cost grows with history), corrections and voids not modelled for TIX, two open WAP risks (section 8.2), and `--require-tested` is a speed bump, not security (real enforcement is permissions).
