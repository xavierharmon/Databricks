# Workspace test plan: everything not yet verified, in one session

Why this exists: the sandbox proved the code builds the right SQL and the right files. It cannot prove what Databricks does with them. This plan lists every
such question, in the order that makes the answers cheapest to get, with what a pass and a fail look like. Do all of it once, fill in the results sheet at the
end, and bring that sheet back. Nothing here is a Databricks behaviour until you have run it.

Time: about two hours, most of it waiting for Job runs. Everything is non-destructive: no step uses `--apply` except where it says so, after reading a dry run.

## Phase 0. Get ready (your laptop and the workspace)

0.1 Unzip `Databricks_10.zip`. Run `py -m pytest -m "not spark"` (expect all passed, 1 skipped), `py tools\contract_tool.py lint` (0 errors) and
    `py tools\catalog_tool.py lint` (0 errors).
0.2 Sync to the Volume (the `sync_to_volume` task of `tix-platform`, or `py tools\sync_to_volume.py`). Expect no STOPPED.
0.3 Update the live `tix-platform` Job to match `resources/tix_platform.job.yml`: it now has a `governance` task after `tag`. (Bundle bind, or add the task by hand
    with the parameters in the YAML.)
0.4 Create the one-off Job from `deploy/workspace_test.job.yml` (Jobs, Create job, menu, Edit as YAML, paste what is under `resources:`). Name:
    `tix-platform-workspace-test`. Do not run it yet.
0.5 Find out what you can do: open Discover in the left sidebar. Note whether it exists, whether you see **Create domain**, and whether you see **Pages**. (Test F1.)

## Phase 1. Run the real Job once (tests A1 to A6)

Run `tix-platform` and wait. For each task note the result, and copy these lines from the output:

| Test | Task | Pass looks like | If it fails |
|---|---|---|---|
| A1 | `lakehouse_tests` | passed count is at least 13, no failures | send the failing test names |
| A2 | `pipeline` | succeeds; the stage summary shows bronze, silver, gold, semantic all done | send the stage that failed and its message |
| A3 | (in `pipeline` output) the `semantic` steps | all 5 metric views created (`mv_fbl_batting`, `mv_fbl_roster`, `mv_sales`, `mv_installments`, `mv_engagement`) and their reconcile/bounds checks pass | send the message. The new `comment:` lines are the thing under test: an error naming `comment` means Databricks rejects them |
| A4 | `tag` | `applied N statements, M skipped`. M should be 0 once the governed tags and domains exist (Phase 4 creates them; M above 0 before that is expected) | note each `skipped:` line and its reason |
| A5 | `governance` | `applied N statements, 0 skipped` (N is about 164: 14 table comments and 150 column comments) | note each `skipped [...]` line |
| A6 | `verify` | passes. OPEN ITEM: `verify` has no `--fixture` while `generate` uses non-default settings, so it may compare against the wrong reference. Record exactly what it says | send the output; we decide the fixture next session |

Copy the **run id** of this run (the number in the run's URL). You need it in Phase 2.

## Phase 2. Run the one-off test Job (tests B, C, D, E1)

Run `tix-platform-workspace-test` with `verify_run_id` = the run id from Phase 1 (type it into the run's parameter box: left blank the certify task only shows `CLOSED: --certify needs --run-id`, which is correct but not the test). Then read each task:

| Test | Task | What to read | Pass | Fail or other |
|---|---|---|---|---|
| B1 | `probe` | line `metric_view_with_measure` | PASS: metric views and `MEASURE()` work on this workspace | FAIL: send the message; metric views are the project's semantic layer, so this is the biggest unknown |
| B2 | `probe` | line `measure_return_types` (INFO) | just record it | |
| B3 | `probe` | line `comments_survive_a_publish_style_overwrite` | PASS: an overwrite keeps comments. FAIL: it drops them (the Job already re-applies them every run via `governance`) | |
| B4 | `probe` | line `certification_tag_syntax` | PASS: the certify SQL is accepted | FAIL: no certification until fixed; send the message |
| B6 | `probe` | lines `alter_set_tags_key_value`, `set_tag_key_only` (and the INFO line `tag_mixed_key_only_form_info`) | PASS on the first two: the `tag` task's two statement forms are accepted before the real run | FAIL: send the message; the tag SQL then needs another form |
| B5 | `probe` | lines `row_filter_on_a_table`, `column_mask`, `metric_view_honours_the_row_filter` | record PASS/FAIL (needed for security work later, not for Ontology) | |
| C1 | `readiness_static` | last lines `READINESS ok=.. gap=.. unknown=..` | gap=0 (the Job file check says UNKNOWN here because it is not on the Volume; that is expected) | send any GAP line |
| C2 | `readiness_live_before` | lines under "Unity Catalog (live)" | OK on: tables exist, table and view comments present, column comments present, data_product tag present | GAP or UNKNOWN: send the whole line. UNKNOWN on a query means my information_schema query is wrong, which is useful to know |
| C3 | `pipeline_rerun` | succeeds | | |
| D | `readiness_live_after_publish` | the same lines as C2, now right after a re-run and BEFORE any governance or tag task. Then ALSO run `SELECT run_id, table_name, published_at FROM pipeline_mlb_dev.governance.gold_publish_log ORDER BY published_at DESC LIMIT 20` and check the test Job's run id appears for the gold tables | the run id is there (gold really was re-published) AND column comments still show OK: the real publish keeps column comments although the probe (B3) says an overwrite drops them | the run id is NOT there: the re-run skipped gold, so D proves nothing about comments. Known from the first run: the 5 metric views lose their tags on every run (CREATE OR REPLACE VIEW), gold tables keep theirs |
| E1 | `certify_dry_run` | `certification gate: open` or `CLOSED: <reason>`, then SET TAG statements printed | `open` | `CLOSED: no verification rows` means `verify` did not write rows for that run id; check Phase 1 A6 and the id |

## Phase 3. Certification, only if B4 passed and E1 said open

3.1 Run a one-off task: `governance --catalog pipeline_mlb_dev --pipeline-root <Volume> --product fbl,tix --certify --run-id <the id> --apply`.
3.2 Test E2: the output says `applied N statements, 0 skipped`. A skipped line naming `ASSIGN` or `system.certification_status` is a permissions problem; send it.
3.3 Test E3: run `readiness ... --live` again; the `certified` line counts tagged tables (the tag name as stored is unverified; if it says 0 after a clean apply, send me the line).

## Phase 4. Domains and glossary terms (tests F, G, I, J)

Files: `docs/import/README.md`, `01_domains.md`, `02_genie_code_prompts.md`, `pages/<domain>.md`. Regenerate with `py tools\catalog_tool.py bulk-export` if you change `catalog/`.

| Test | Step | Pass | Fail or other |
|---|---|---|---|
| F1 | Discover exists; **Create domain** and **Pages** are visible (Phase 0.5) | you see them | if Discover or Create domain is missing, stop Phase 4: Domains/Pages are not available to you. Record it. The SQL tags and comments still work |
| F2 | Create the governed tag for the first domain, from the Create domain dialog | the tag is created | a permission message: record it word for word |
| F3 | Create the **`data_platform`** domain from `01_domains.md` (fields are copy-ready). Publish it | it appears on Discover | record the error |
| F4 | Create the `sales` domain, then the subdomain `sales/ledger`. Look at the governed tag Databricks produced for the subdomain | the tag is exactly `sales/ledger` | any other tag key: stop and tell me; the `tag` task uses that exact key |
| F5 | Create the remaining domains from `01_domains.md`, then re-run the `tag` task of `tix-platform` | `skipped 0`; each domain page shows its assets (tables carry the domain tag) | skipped lines: send them |
| G1 | Discover, Pages, Create page, open the Genie Code pane: is **Bulk import pages** offered? | yes | record what is offered instead |
| G2 | Import `pages/data_platform.md` with its prompt from `02_genie_code_prompts.md` (attach with the plus icon). Review the proposal BEFORE confirming | 4 Pages proposed: Data contract, Data product, Medallion architecture, Quarantine. Titles, synonyms and description match the file; the body matches word for word | note every difference. Whether the file type is accepted at all is also a result. If Markdown is refused, say so |
| G3 | Confirm the import, open each draft Page, publish them | Pages are published under `Data Platform` | record the error |
| G4 | Repeat G2 and G3 for the other six domains | | note differences per domain |
| G5 | In Genie One (`<workspace>/one`) ask: "What is a data contract?" Open the response's **Genie Ontology** / Thinking steps | the Page is cited as a snippet or source | not cited: send the question and what the thinking steps show |
| I1 | OPTIONAL (only if F1 passed): `curl -H "Authorization: Bearer $DATABRICKS_TOKEN" $DATABRICKS_HOST/api/2.0/domains` | 200 and a list (domains you created) | 401 token wrong; 403/404 the API is not available to you |
| I2 | OPTIONAL: `py tools\catalog_tool.py publish` (dry run), read it | it lists what it would create or update | |

If G2 shows the proposal rewords the text, the bulk import is fine for a first pass but not exact. The exact alternative is `catalog_tool.py publish` (needs I1 to pass).

## Phase 5. Genie One on the semantic layer (tests H, J)

Each question has an answer you can check directly. Run the SQL in a notebook or the SQL editor, then ask Genie One the question and compare.

| Test | Ask in Genie One | Check with SQL | Pass |
|---|---|---|---|
| H1 | "How many home runs were hit in total?" | `SELECT MEASURE(home_runs) FROM pipeline_mlb_dev.semantic.mv_fbl_batting` | same number |
| H2 | "What is total earnings?" | `SELECT MEASURE(total_earnings) FROM pipeline_mlb_dev.semantic.mv_sales` | same number |
| H3 | "What is our conversion rate and how is it defined?" | `SELECT MEASURE(conversion_rate) FROM pipeline_mlb_dev.semantic.mv_engagement` | same number, and the answer cites the Page "Conversion rate" (needs Phase 4 done) |
| H4 | "How many closed sales are there now?" | `SELECT MEASURE(closed_now) FROM pipeline_mlb_dev.semantic.mv_installments` | same number |
| J1 | for each answer, open the Genie Ontology / Thinking steps | a Snippet from the metric view, with the comment text you wrote | no snippet: Ontology may not be on for this workspace; record it |
| J2 | ask for something that is only in a column comment, e.g. "what does saw_price_drop mean?" | | the answer uses the corrected description ("between the first visit and the purchase") |

## Results sheet (copy this, fill it in, bring it back)

| Test | PASS / FAIL / N/A | Notes (paste the exact message for any FAIL) |
|---|---|---|
| A1 lakehouse_tests count | | |
| A2 pipeline | | |
| A3 metric views created with new comments | | |
| A4 tag (applied / skipped) | | |
| A5 governance (applied / skipped) | | |
| A6 verify | | |
| B1 metric_view_with_measure | | |
| B2 measure_return_types | | |
| B3 comments_survive overwrite | | |
| B4 certification_tag_syntax | | |
| B5 row filter / column mask | | |
| C1 readiness static | | |
| C2 readiness live (before) | | |
| D readiness live after publish | | |
| E1 certify dry run (open/CLOSED) | | |
| E2 certify applied | | |
| E3 certified count | | |
| F1 Discover / Create domain visible | | |
| F2 governed tag created | | |
| F3 data_platform domain | | |
| F4 subdomain tag is exactly sales/ledger | | |
| F5 other domains + tag task skipped 0 | | |
| G1 Bulk import offered | | |
| G2 data_platform import fidelity | | |
| G3 pages published | | |
| G4 other six domains | | |
| G5 Genie One cites a Page | | |
| H1 home runs | | |
| H2 total earnings | | |
| H3 conversion rate + Page cited | | |
| H4 closed sales now | | |
| I1 domains API (optional) | | |
| J1 Ontology snippet shown | | |
| J2 corrected description used | | |

Also bring: the `READINESS ok= gap= unknown=` line from C1, C2 and D, the run id, and whether Free Edition showed anything labelled Domains, Pages or Ontology.
