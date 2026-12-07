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
