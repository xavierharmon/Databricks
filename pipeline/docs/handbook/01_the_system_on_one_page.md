# Chapter 1. The whole system on one page, and one row's journey

Track: DE and AE.

## 1.1 The problem this design solves

**Predict first:** you must add a new table to a pipeline that has 30 tables. In a typical hand-written pipeline, how many places do you edit?

In a pipeline where each table has its own notebook, the answer is "the notebook, the quality checks, the schema documentation, the scheduling order, and the catalog
comments", and they drift apart. This project's answer is that **a table is described once, in a contract (a YAML file), and the engine derives everything else from it**:

| Question | Where the answer lives |
|---|---|
| What columns and types does it have? | the contract's `schema` / `properties` |
| What makes a row bad, and what happens to it? | the contract's `quality` rules, each with an `action` |
| What must run before it? | the contract's `dependsOn` and foreign-key `relationships` |
| What is its comment in Unity Catalog? | the contract's description |

`[code]` `lakehouse/runner.py` states the principle in its docstring: *"Adding a table means adding contracts (and for gold a transform SQL), not editing the runner."*
`lakehouse/plan.py` states the other half: *"The order in which tables must be built is already written down in the contracts."*

What you pay for this: a custom engine that you must understand and maintain (the reason this handbook exists), and a design that reloads whole files every run (a known
cost; the incremental experiment in Update 17 is meant to measure it). How this compares with Databricks-native features (Lakeflow expectations, Auto Loader and so on)
is `[reasoned]` here and will be researched with citations in the capstone; do not quote a comparison from this chapter.

## 1.2 The system on one page

```
Git (repo)
  |  tools/sync_to_volume.py   lint first; copy; build lakehouse.zip; write VERSION.json last
  v
Volume  /Volumes/pipeline_mlb_dev/governance/pipeline        <- the runtime reads THIS, never Git
  contracts/  transforms/  definitions/  policy/  tools/  tests/  code/lakehouse.zip
  |
  |  Databricks Job "tix-platform"  (one Python script task per step)
  v
landing files --bronze--> silver --silver--> gold_stage --audit--> gold --semantic--> metric views
 (Volume)       text        typed+rules      built, audited     published    governed KPIs
                                  |                                  |
                         governance.* tables  <-- every step logs here, the report reads here
  |
  v  tag -> governance (comments) -> verify -> certify -> readiness
Unity Catalog: tags, comments, certification  ->  Genie One reads them
```

`[code]` The five layer names and where they are written: bronze tables in schema `bronze`, silver in `silver`, gold built in `gold_stage` then copied to `gold`, metric views
in `semantic`, all bookkeeping in `governance` (`lakehouse/governance.py`).

## 1.3 The Job, in order

`[code]` from `resources/tix_platform.job.yml` (`depends_on` lines):

| Task | Depends on | One-line purpose |
|---|---|---|
| `sync_to_volume` | none | copy the repo to the Volume so the run uses a known, versioned copy |
| `lakehouse_tests` | `sync_to_volume` | run the Spark tests inside Databricks before anything touches data |
| `generate` | `lakehouse_tests` | create synthetic tix files |
| `check` | `generate` | sanity-check those files |
| `deliver` | `check` | put the files in the landing folders |
| `pipeline` | `deliver` | bronze, silver, gold, semantic, report |
| `tag` | `pipeline` | domain and data-product tags |
| `governance` | `tag` | table and column comments |
| `train_model` | `pipeline` | train and score the ML models |
| `verify` | `pipeline` | generic checks of the run |
| `certify` | `tag`, `governance`, `verify` | certify the 19 objects, only behind the gate |
| `readiness` | `certify` (`run_if: ALL_DONE`) | print a report even when something failed |

The "why this order" for each task gets its own chapter. The pattern to notice now: **cheap checks first, data work in the middle, metadata and trust last**.

## 1.4 What one `pipeline` task does

**Predict first:** the `pipeline` task fails halfway. Does it still produce a report?

`[code]` `run_pipeline.py` is a launcher of about 60 lines. `_make_importable` puts `lakehouse.zip` on `sys.path`, then:

```python
from lakehouse.runner import main
rc = main()
if rc:                    # exit only on failure: Databricks marks a script task that calls sys.exit(0) as failed
    sys.exit(rc)
```

`lakehouse/runner.py main()` then does this, in this order:
1. `load_contracts` and `load_definitions` read the YAML and metric-view SQL from the Volume.
2. `resolve_products` turns `--product all` into every product that has a source contract (here `fbl` and `tix`).
3. `planner.build_multi_plan` derives the order. `[code]` In `plan.py` the sort is "always picking the alphabetically first ready step so the order is stable run to run".
4. `execute("setup", ...)`, then (only with `--require-tested`) `tested`, then `contracts`: create schemas and governance tables; lint and record every contract version.
5. For each planned step, `blocked(...)` decides whether to skip it; otherwise `execute` runs it inside a `try/except`, logs `ok` or `failed` to the step log, and keeps going or skips per the **failure policy** (`stop` by default: skip everything after the first failure; `isolate`: skip only dependents).
6. `report.run(ctx, failure)` **always runs**, then `main` returns 1 on any failure and 0 otherwise.

So the answer to the prediction is yes: the report is written even after a failure, as long as setup got far enough to create the step log. `[sandbox]` The planner printed
**56 numbered lines** for `--product fbl,tix` today (53 steps, plus setup, contracts and report).

## 1.5 One row's journey: player P027

We follow one real row. `[code]` `data/fbl/players.csv` line 28:

```
P027,Alex,Briggs,2000-08-21,R,R,T06,LF,74,900,
```

A 900 lb player, with no nickname. This row is planted on purpose: it is the case that shows what each layer does and does not catch.

**Predict first:** which layer rejects him? Bronze, silver, gold, or none?

**Landing (by hand).** `[workspace]` You uploaded the FBL files to `landing/fbl/players/players.csv`. The Job's `deliver` task only stages tix. The source contract says where to look:
`landingFolder: players`, `fileName: players.csv` (`contracts/source/fbl_source_player.yaml`).

**Bronze** (`lakehouse/stages/bronze.py run`). The file is read with `option("inferSchema", "false")`, so every value is text, "900" included. The stage checks two things and records them in
`governance.dq_rule_results`: `BRZ-001` expected columns are present, `BRZ-002` the file is not empty. Then it writes `bronze.fbl_player` with three extra columns: `_row_id`,
`_source_file` (from `_metadata.file_path`) and `_ingested_at`. The module docstring explains the choice: *"it must not convert, clean or filter... All judgment happens in silver."*
Result: P027 passes. Bronze never looks at weights.

**Silver** (`lakehouse/stages/silver.py run`). Two calls matter:
- `spark.sql(typed_select(sv, src))`: the typing SELECT is **generated from the silver and source contracts**, not hand-written. "900" becomes a number here, with the type the silver contract declares (I have not checked which numeric type).
- `apply_rules(..., mode="filter")` applies the contract's rules. The one for weight is `PLR-008` in `contracts/silver/fbl_silver_player.yaml`:

```yaml
- name: PLR-008
  description: 'Weight outside 120-350 lb is unusual: logged, row kept'
  implementation: {rule_type: range, columns: [weight_lb], expression: 120 AND 350, action: warn}
```

`action: warn` means *the row stays and the violation is logged* (`src/lib/dq_engine.py` docstring). So P027 is **flagged but kept**, and lands in `silver.fbl_player`. Rows with action `quarantine`
would instead go to `governance.dq_quarantine` with their original text (`_raw`) so they can be sent back to the owner.

**Gold** (`lakehouse/stages/gold.py`). The transform is plain SQL, `transforms/gold/dim_player.sql`:

```sql
SELECT player_id, first_name, last_name, concat(first_name, ' ', last_name) AS full_name, birth_date, bats, throws,
       team_id, position, height_in, weight_lb, coalesce(nickname, 'None') AS nickname
FROM silver.fbl_player
```

Two things to see. `coalesce(nickname, 'None')` is why gold is NULL-free: P027's empty nickname becomes the text `None`. And nothing here filters weight, so he is built into
`gold_stage.fbl_dim_player`. `build()` then audits that staged table (rules in `assert` mode, a row-count reconciliation to silver `GLD-RECON`, schema conformance) and records an
audit fingerprint. Only the separate `gold-publish` step copies it to `gold.fbl_dim_player`, and only if every gold audit in the run passed. P027 is published.

**Semantic** (`lakehouse/stages/semantic.py run`). `sql/fbl/metric_views/mv_fbl_roster.sql` creates the view on `gold.fbl_dim_player`. The semantic contract then tests it. Test `SEM-FBLR-004` is a
`bounds` test: average weight by team and position must lie between 120 and 350, at `severity: warning`. Its description says why it exists: silver only warns, *"so this test surfaces any
that reached gold."* `[code]` `docs/DATA_CONTRACTS.md` records the finding: the 900 lb player pulls the Redrock Coyotes / LF average out of bounds. This is the end of the answer to the prediction:
**no layer rejects him; the pipeline was designed to let him through and to say so twice** (silver warning, semantic warning). Promoting `PLR-008` to `quarantine` is a business decision
that would change the answer key.

**Consumers.** The metric view is what analysts and Genie One use. `[workspace]` Certification of the 5 metric views and 14 gold tables was applied and verified in your workspace, and Genie One
cited a published Page. Whether Genie surfaces the P027 warning was not tested.

### Check it yourself (designed, not proven for P027)
In your workspace after a Job run, these should show him at every layer. Predict each result first.
```sql
SELECT weight_lb FROM pipeline_mlb_dev.bronze.fbl_player   WHERE player_id = 'P027';  -- text
SELECT weight_lb FROM pipeline_mlb_dev.silver.fbl_player   WHERE player_id = 'P027';  -- number
SELECT nickname  FROM pipeline_mlb_dev.gold.fbl_dim_player WHERE player_id = 'P027';  -- the text None
SELECT * FROM pipeline_mlb_dev.governance.dq_rule_results WHERE rule_id = 'PLR-008' ORDER BY 1 DESC LIMIT 5;
```

## 1.6 Break it on purpose

Goal: prove that the action, not the rule, decides what happens to P027.
1. In `contracts/silver/fbl_silver_player.yaml`, change PLR-008 `action: warn` to `action: quarantine` and raise the contract `version` (MAJOR if you consider it breaking).
2. Run `py tools\contract_tool.py lint` (expect it to pass) and `py tools\contract_tool.py diff --git-ref origin/main` (it classifies the change against the version bump).
3. Expected `[reasoned]`: after a run, P027 is absent from `silver.fbl_player`, present in `governance.dq_quarantine`, and the FBL gold numbers in `tests/golden/golden.json` no longer match, so the golden test fails.
Revert it afterwards. I have not run this in the sandbox yet; the next session can, before you do it in the workspace.

## 1.7 Why here (the position of each layer)

- Typing happens in **silver, not bronze**, so a bad value cannot make the load fail or be silently altered; it is counted and reported.
- Rules run **with** typing, because the typing SELECT keeps `_raw` (the original text) and that is what lets a rejected row go back to its owner unchanged.
- Gold is built in **`gold_stage`**, audited, then published, so a failed audit leaves consumers' tables exactly as they were (`gold.py` docstring).
- Metric views come **after publish** because they read published gold.
- Metadata tasks (`tag`, `governance`, `certify`) come **after** the data tasks, because they describe tables that must exist and be verified first.

## 1.8 Teach it in 10 minutes

- **One sentence:** a table is described once in a contract, and the engine derives its order, its checks and its metadata from that file.
- **Three talking points:** (1) every layer has one job (bronze keeps text, silver types and judges, gold models, semantic defines the numbers); (2) a rule's action decides what happens to a bad row, so P027 can pass on purpose; (3) the report is always written.
- **Whiteboard:** the diagram in 1.2, then draw P027 as a dot moving left to right, and mark where each layer looks at him.
- **Live demo:** run the four SQL lines above, then change PLR-008 to `quarantine` and run `plan` and `lint` to show the contract, not code, changed the behaviour.

## 1.9 Self-check (answers at the bottom)

1. Which file tells the runner what order to build tables in, and which fields does the planner read?
2. Why is every bronze column text?
3. What does `action: warn` do to a row, compared with `quarantine`?
4. Why does gold get built in `gold_stage` first?
5. The `pipeline` task fails in `silver:player`. Under the default policy, what happens to `gold:dim_player` and to the report?

**Answers.** (1) The contracts: the planner reads `dependsOn`, `alsoDependsOn` and foreign-key `relationships` (`plan.py`). (2) So a bad value can never fail the load or be altered; judgment happens in silver. (3) `warn` keeps the row and logs a violation; `quarantine` removes it from the clean table and writes it with the reason to `governance.dq_quarantine`. (4) So a failed audit never changes the published gold tables. (5) It is skipped (policy `stop` skips everything after the first failure), and the report still runs.
