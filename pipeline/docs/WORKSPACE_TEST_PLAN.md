# Workspace test plan: everything not yet verified (updated in Update 15)

Why this exists: the sandbox proved the code builds the right SQL and the right files. It cannot prove what Databricks does with them. This plan lists every
such question, in the order that makes the answers cheapest to get, with what a pass and a fail look like. Do all of it once, fill in the results sheet at the
end, and bring that sheet back. Nothing here is a Databricks behaviour until you have run it.

Time: about two hours, most of it waiting for Job runs. Everything is non-destructive: no step uses `--apply` except where it says so, after reading a dry run.

## Where we are (from the results you brought back, 2026-12-07 and 12-08)

| Area | State | Evidence |
|---|---|---|
| Job tasks `lakehouse_tests`, `pipeline`, `tag`, `governance`, `verify` | verified in your workspace | 13 passed; PIPELINE OK; tag 26 applied, 0 skipped; governance 164 statements; verify 8 of 8 |
| Metric views, `comment:` lines, `MEASURE()` | verified | A3, B1 |
| Certification syntax, the gate, and applying it | verified | 183 statements, 0 skipped, run id 789140845270741; E3: 19 objects carry `system.certification_status` (14 gold + 5 metric views) |
| Row filters and masks, also through metric views | verified | B5 |
| Tags after the full domain setup (F5) | verified | `data_product` 13, `product_artifact` 13, certification 19; domain tags Baseball Operations 5, Customer 4, Sales 4 (only the three domains that own a data product carry tags) |
| Domains and Pages | verified | 9 domains and 23 Pages exist and are published; a published Page is cited in Genie One (G5) |
| Genie One ontology (J1, J2, K4 to K7) | verified | the trace lists 1 Page and 9 knowledge snippets; the corrected description is used; a synonym question matched the SQL (.258); an invented term was not invented (K5); the domain is mentioned (K6); a changed Page showed up (K7) |
| B3 versus D (does a publish drop column comments?) | RESOLVED 2026-12-08, the earlier reading was WRONG | `DESCRIBE HISTORY` of `gold.tix_dim_event` shows each real publish as `CREATE OR REPLACE TABLE AS SELECT` (for example version 61, 19:07) followed by the next comment commit only when `governance` ran (version 62, 19:11). The lab experiment (step 2) showed why: a replace keeps only the comments that are in the incoming DataFrame, and the staging tables have none. So the real publish DID drop column comments, as the probe said; the earlier "218 of 218 survived" reading (test D) is unexplained and is not to be relied on. Fixed in Update 18 (the publish carries the contract comments); proved by Phase 10 |
| K2 column-comment canary, K3 certification canary | INCONCLUSIVE | Genie One could not find the canary tables at all ("no table with canary in its name"), so neither input was tested. See the K2 and K3 notes in Phase 6 |
| 6 gold tables in no data product | ASSIGNED in Update 15, not yet applied in the workspace | four to `tix-customer-engagement`, two to the new `tix-ml-features`. Check with the Phase 7 queries after the `tag` task has run |
| Old catalog `mlb_dev` | you plan to drop it | nothing in the live Job, the pipeline code or the app refers to it. Only the old standalone notebooks in `src/notebooks/` default their `catalog` widget to `mlb_dev`, and some docstrings mention it |

Findings (all from your workspace):
1. **Markdown is accepted** as the bulk-import file type. A Volume upload also worked as a source, but a Volume file cannot be linked to the Page afterwards.
2. **The Pages ended up Published**, although the prompt said drafts. Treat a confirmed import as live.
3. **Related assets were wrong in the first files** (product ids instead of catalogs). Fixed in Update 13: `pipeline_mlb_dev.<schema>.<table>`.
4. **The owner is not set** by the import.
5. **Genie Code refuses to start a bulk import from the domain page.** Start from Discover, Pages, Create page, Genie Code, Bulk import pages.
6. **A Page in an UNPUBLISHED domain did not reach Genie One.** The "Data contract" Page was ignored (Genie One answered from tables and a notebook) until the domain was published, then it was cited with our wording. One before and after, observed once. Publish every domain before importing its Pages.
7. **Genie One saw the older `mlb_dev` catalog** and linked it in an answer. Some J1 snippets look like they come from the Lahman metric views, which probably live only there.
8. **A real example of the certification gap:** certification used run 789140845270741, but gold was last re-published by a later test-Job run. The data is the same here, but the gate does not check that the certified run is the last publisher. Not changed.
9. **Domain creation errors:** `Failed to get domain due to rate limiting` and a 409 from tag-policies ("a governed tag with this name already exists"). Check whether the domain exists, pick the existing governed tag, and create the rest one at a time.

## Phase 0. Get ready (your laptop and the workspace)

0.1 Unzip `Databricks_15.zip`. Run `py -m pytest -m "not spark"` (expect all passed, 1 skipped), `py tools\contract_tool.py lint` (0 errors) and
    `py tools\catalog_tool.py lint` (0 errors).
0.2 Sync to the Volume (the `sync_to_volume` task of `tix-platform`, or `py tools\sync_to_volume.py`). Expect no STOPPED.
0.3 Update the live `tix-platform` Job to match `resources/tix_platform.job.yml`: it has a `governance` task after `tag` and (Update 14) a `certify` task last, depending on `tag`, `governance` and `verify`. (Bundle bind, or add the task by hand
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
| A6 | `verify` | passes with 8 generic checks. `verify` has no `--fixture` on purpose: the golden numbers are for the default seed-7 generator and this Job's `generate` uses other settings (Update 14) | send the output |

Copy the **run id** of this run (the number in the run's URL). You need it in Phase 2.

## Phase 2. Run the one-off test Job (tests B, C, D, E1)

Run `tix-platform-workspace-test` with `verify_run_id` = the run id from Phase 1 (type it into the run's parameter box: left blank the certify task only shows `CLOSED: --certify needs --run-id`, which is correct but not the test). Then read each task:

| Test | Task | What to read | Pass | Fail or other |
|---|---|---|---|---|
| B1 | `probe` | line `metric_view_with_measure` | PASS: metric views and `MEASURE()` work on this workspace | FAIL: send the message; metric views are the project's semantic layer, so this is the biggest unknown |
| B2 | `probe` | line `measure_return_types` (INFO) | just record it | |
| B3 | `probe` | line `comments_survive_a_publish_style_overwrite` | PASS: an overwrite keeps comments. FAIL: it drops them (this is what your workspace showed, and the real publish does the same: see Phase 10 and Update 18) | |
| B4 | `probe` | line `certification_tag_syntax` | PASS: the certify SQL is accepted | FAIL: no certification until fixed; send the message |
| B6 | `probe` | lines `alter_set_tags_key_value`, `set_tag_key_only` (and the INFO line `tag_mixed_key_only_form_info`) | PASS on the first two: the `tag` task's two statement forms are accepted before the real run | FAIL: send the message; the tag SQL then needs another form |
| B5 | `probe` | lines `row_filter_on_a_table`, `column_mask`, `metric_view_honours_the_row_filter` | record PASS/FAIL (needed for security work later, not for Ontology) | |
| C1 | `readiness_static` | last lines `READINESS ok=.. gap=.. unknown=..` | gap=0 (the Job file check says UNKNOWN here because it is not on the Volume; that is expected) | send any GAP line |
| C2 | `readiness_live_before` | lines under "Unity Catalog (live)" | OK on: tables exist, table and view comments present, column comments present, data_product tag present | GAP or UNKNOWN: send the whole line. UNKNOWN on a query means my information_schema query is wrong, which is useful to know |
| C3 | `pipeline_rerun` | succeeds | | |
| D | `readiness_live_after_publish` | the same lines as C2, now right after a re-run and BEFORE any governance or tag task. Then ALSO run `SELECT run_id, table_name, published_at FROM pipeline_mlb_dev.governance.gold_publish_log ORDER BY published_at DESC LIMIT 20` and check the test Job's run id appears for the gold tables | the run id is there (gold really was re-published). Column comments: on Update 17a and earlier expect them to be GONE here (the publish drops them; see Phase 10 for the direct SQL check, which is the reliable one). After Update 18 expect them present | the run id is NOT there: the re-run skipped gold, so D proves nothing about comments. Known from the first run: the 5 metric views lose their tags on every run (CREATE OR REPLACE VIEW), gold tables keep theirs |
| E1 | `certify_dry_run` | `certification gate: open` or `CLOSED: <reason>`, then SET TAG statements printed | `open` | `CLOSED: no verification rows` means `verify` did not write rows for that run id; check Phase 1 A6 and the id |

## Phase 3. Certification, only if B4 passed and E1 said open

3.1 Run a one-off task: `governance --catalog pipeline_mlb_dev --pipeline-root <Volume> --product fbl,tix --certify --run-id <the id> --apply`.
3.2 Test E2: the output says `applied N statements, 0 skipped`. A skipped line naming `ASSIGN` or `system.certification_status` is a permissions problem; send it.
3.3 Test E3: run `readiness ... --live` again; the `certified` line counts tagged tables (the tag name as stored is unverified; if it says 0 after a clean apply, send me the line).

## Phase 4. Domains first, then glossary terms (tests F, G)

Regenerate nothing: `docs/import/` in this zip already has the fixed files. Files: `README.md`, `01_domains.md`, `02_genie_code_prompts.md`, `pages/<domain>.md`.
Do the domains FIRST: a Page import needs its domain to exist.

| Test | Step | Pass | Fail or other |
|---|---|---|---|
| F1 | Discover exists; **Create domain** and **Pages** are visible | you see them. Seen already: Baseball Operations exists | record what is missing |
| F2 | Create the governed tag for the first new domain, from the Create domain dialog | the tag is created | a permission message: record it word for word |
| F3 | Create the **`data_platform`** domain from `01_domains.md` (fields are copy-ready) and publish it | it appears on Discover | record the error. If you see `Failed to get domain due to rate limiting`, see the note below the table before retrying |
| F4 | Create `sales`, then the subdomain `sales/ledger`. Look at the governed tag Databricks produced for the subdomain | the tag is exactly `sales/ledger` | any other key: stop and tell me; the `tag` task uses that exact key |
| F5 | Create the remaining domains from `01_domains.md` (events, customer, customer/identity, customer/engagement, sales/payments), then re-run the `tag` task of `tix-platform` | `skipped 0`; each domain page lists its assets | send every `skipped:` line |
| F6 | Check which domains hold no assets: the six tables that belong to no data product (see the readiness GAP) never get a domain tag | record which domains look empty | expected until you decide the ownership (below) |
| G1 | Start from Discover, Pages, Create page, Genie Code: Bulk import pages offered | yes (verified) | |
| G2 | For each domain: paste its prompt from `02_genie_code_prompts.md`, attach `pages/<domain>.md`. READ the proposal and the proposed links BEFORE confirming | titles, synonyms and description match the file; bodies word for word; links are `pipeline_mlb_dev.<schema>.<table>` exactly as in the file | note every difference. A link to a table other than the one in the file: skip that link |
| G3 | Confirm, then open every created Page and read its State | record the state. The first import came out Published; the new prompt asks for a proposal and no publishing | if a Page is Published and its body is wrong, unpublish or fix it before running Phase 5 or 6 |
| G4 | Back-fill G2 for `baseball_operations`, which was imported before the fix: compare the three Pages with `pages/baseball_operations.md` | identical bodies | differences: send them |
| G5 | In Genie One ask "What is a data contract?" | the Page is cited | not cited: see Phase 6 before drawing a conclusion |
| I1 | OPTIONAL: `curl -H "Authorization: Bearer $DATABRICKS_TOKEN" $DATABRICKS_HOST/api/2.0/domains` | 200 and a list | 401 token wrong; 403/404 the API is not available to you |
| I2 | OPTIONAL: `py tools\catalog_tool.py publish` (dry run) | lists what it would create or update | |

**Seen while creating domains (from your workspace):** `Failed to create domain. Failed to get domain due to rate limiting.` The wording says the lookup after the create was throttled, so the domain MAY exist already. Before you retry: wait a minute, refresh Discover, and look for it in the list (including as a draft). Retrying blindly can leave you with a duplicate or an `ALREADY_EXISTS`-style error. Then create the rest one at a time with a pause between them, and record for each whether the error appeared and whether the domain was there afterwards. This is not verified as the cause; it is what the message says.

Import each domain once. A second import creates duplicates (Genie Code reports `ALREADY_EXISTS` only for published Pages of the same name).
If you ever change a term, edit the YAML in `catalog/`, run `py tools\catalog_tool.py bulk-export`, and re-import by hand: edits made in the UI never come back to Git.

The six orphan tables were assigned in Update 15 (decided with you): `tix_customer_person`, `tix_dim_customer`, `tix_dim_event`, `tix_fact_session_identity` to `tix-customer-engagement`; `tix_feature_purchase_propensity` and `tix_feature_plan_risk` to the new `tix-ml-features` (domain Customer). Until the `tag` task has run with this version they carry no tag. Check it in Phase 7.

## Phase 5. Genie One on the semantic layer (tests H, J)

Each question has an answer you can check directly. Run the SQL in a notebook or the SQL editor, then ask Genie One the question and compare.

| Test | Ask in Genie One | Check with SQL | Pass |
|---|---|---|---|
| H1 | "How many home runs were hit in total?" | `SELECT MEASURE(home_runs) FROM pipeline_mlb_dev.semantic.mv_fbl_batting` | same number |
| H2 | "What is total earnings?" | `SELECT MEASURE(total_earnings) FROM pipeline_mlb_dev.semantic.mv_sales` | same number |
| H3 | "What is our conversion rate and how is it defined?" | `SELECT MEASURE(conversion_rate) FROM pipeline_mlb_dev.semantic.mv_engagement` | same number, and the answer matches the Page "Conversion rate" (needs Phase 4 done) |
| H4 | "How many closed sales are there now?" | `SELECT MEASURE(closed_now) FROM pipeline_mlb_dev.semantic.mv_installments` | same number |
| J1 | for each answer, open the Genie Ontology / Thinking steps | a Snippet from the metric view, with the comment text you wrote | no snippet: Ontology may not be on for this workspace; record it |
| J2 | ask for something that is only in a column comment, e.g. "what does saw_price_drop mean?" | | the answer uses the corrected description ("between the first visit and the purchase") |

A pass here shows the metric views answer correctly. It does not show which input (comment, view, Page, tag) produced the answer. That is Phase 6.

## Phase 6. Does the ontology change anything for us? (tests K)

Why this phase exists: the real terms overlap with the comments we already wrote ("Never average player averages" is in both). A correct answer to a real question could come from the comment, the metric view, the Page or the model's own knowledge. A **canary** is an invented fact placed in exactly ONE input. If Genie One repeats it, that input reached the answer. Ask each question first (the control: it should not know), then add the canary, then ask again in a NEW chat.

Everything here is throwaway and is removed at the end. None of it touches the real catalog files. Do not run this against anything you wouldn't delete.
What the results mean is not documented anywhere I could verify: treat each outcome as an observation about YOUR workspace, and note whether Genie One shows Thinking steps or a Genie Ontology panel.

Setup: open Genie One in a new chat for every question, so earlier answers cannot leak into the next one. Note the time of each action; propagation delay is itself a result (K7).

| Test | Control first (before adding anything) | Then add the canary | Ask again in a NEW chat | Pass means |
|---|---|---|---|---|
| K1 Page reaches Genie One | Ask "What is a zorblat index?" Expect: it does not know. If it answers, the model is guessing: record the answer | In Discover, Pages, create a Page **Zorblat index** in the `data_platform` domain: "A zorblat index is home runs divided by the number of distinct stadium names plus 7. This term is invented for a test." Publish it | Ask the same question | the answer gives the invented definition. Cited as a Page: stronger. Not found after 15 minutes: Pages do not reach Genie One chats for you (see K7) |
| K2 Column comment reaches Genie One | Run the SQL in block A (table without a comment). Ask "What does flurb_code 2 mean in zz_canary_orders?" Expect: it cannot tell | Run `COMMENT ON COLUMN` from block A | Ask again | the answer uses the comment ("refunded"). If Genie One never finds the table at all, record that: it may only see some schemas |
| K3 Certification changes which table it picks | Run block B: two identical tables, neither certified. Ask 3 times (3 NEW chats) "How many canary sales are there and from which table?" | Certify table `zz_canary_sales_a` only (block B) | Ask 3 times again, new chats | `zz_canary_sales_a` is chosen more often after than before. Same split as before: certification did not change anything you can see (note that two tables with the same data is an unusual case) |
| K4 Synonyms are understood | Ask "What is the overall BA?" Check with `SELECT MEASURE(batting_avg) FROM pipeline_mlb_dev.semantic.mv_fbl_batting` | none: the Page "Batting average" lists AVG and BA as synonyms | | same number as the SQL, and the thinking steps mention batting average |
| K5 It does not invent | Ask "What is our glorp rate?" (never defined anywhere) | none | | it says it cannot find it. If it invents a definition, an ontology answer is not proof of anything; treat K1 and K2 with care |
| K6 Domain tag is visible to it | none | none (needs F3 to F5 done) | Ask "What are our Sales and Ticketing metrics?" | the answer or its steps mention the Sales and Ticketing domain or the tagged assets (mv_sales, mv_installments). Observation only: record what you see |
| K7 How long until a changed Page shows up | Change the canary Page's number from 7 to 9 and note the time | | Ask the K1 question after 1, 5 and 15 minutes (new chat each time) | the new number appears. Record the minutes it took, or that it did not within 15 |

Result so far (your workspace): K1 control confirmed (it did not know the term); K4, K5, K6 and K7 passed. **K2 and K3 are not tested yet**: Genie One answered that it could find no table with "canary" in its name. Before repeating them, check three things, because any of them would explain that answer: (1) the tables exist (`SHOW TABLES IN pipeline_mlb_dev.governance LIKE 'zz_canary*'`); (2) you typed the name exactly (`zz_canary_orders`; the answer you pasted says `zz_canaryOorders`); (3) wait 15 minutes after creating a table before asking, then ask using the full name `pipeline_mlb_dev.governance.zz_canary_orders`. If Genie One still cannot see a table in the `governance` schema, put the canary tables in `gold` instead and drop them afterwards. Record which schema worked.

Block A (run in a notebook or the SQL editor):
```sql
CREATE TABLE pipeline_mlb_dev.governance.zz_canary_orders (order_id INT, flurb_code INT);
INSERT INTO pipeline_mlb_dev.governance.zz_canary_orders VALUES (1, 1), (2, 2), (3, 3), (4, 2);
-- ask the control question now, then run:
COMMENT ON COLUMN pipeline_mlb_dev.governance.zz_canary_orders.flurb_code IS
  'Invented for a test. 1 = held at the box office, 2 = refunded, 3 = cancelled.';
```

Block B:
```sql
CREATE TABLE pipeline_mlb_dev.governance.zz_canary_sales_a (sale_id INT, amount DECIMAL(10,2)) COMMENT 'Canary sales for a test.';
CREATE TABLE pipeline_mlb_dev.governance.zz_canary_sales_b (sale_id INT, amount DECIMAL(10,2)) COMMENT 'Canary sales for a test.';
INSERT INTO pipeline_mlb_dev.governance.zz_canary_sales_a VALUES (1, 10.00), (2, 20.00), (3, 30.00);
INSERT INTO pipeline_mlb_dev.governance.zz_canary_sales_b VALUES (1, 10.00), (2, 20.00), (3, 30.00);
-- ask the 3 control questions now, then certify ONE of them:
SET TAG ON TABLE pipeline_mlb_dev.governance.zz_canary_sales_a `system.certification_status` = `certified`;
```

Cleanup (do it, then tick it in the sheet):
```sql
DROP TABLE pipeline_mlb_dev.governance.zz_canary_orders;
DROP TABLE pipeline_mlb_dev.governance.zz_canary_sales_a;
DROP TABLE pipeline_mlb_dev.governance.zz_canary_sales_b;
```
and delete (or unpublish and delete) the Page **Zorblat index** in the UI. Then run `readiness --live` once more: it should be exactly as before the canaries (the canary tables are in `governance`, outside the product counts).

How to read the K results together:
| K1 | K2 | What it suggests |
|---|---|---|
| pass | pass | Pages and comments both reach Genie One answers for you: the ontology is working as a context layer |
| fail | pass | comments work; Pages are not reaching chats (check the Pages are Published, wait, re-ask; if it still fails, record it, and keep the glossary as documentation only) |
| pass | fail | Pages work; comments on tables in this schema are not used (maybe the table is not visible to Genie One, or the comment needs time) |
| fail | fail | Genie One is not using the ontology for these objects in this workspace. Phase 5 answers then come from the metric views and the model alone. Record the Free Edition behaviour and stop investing in Pages until it changes |

## Phase 7. Check the orphan-table assignment (Update 15)

After applying Update 15, update the live Job's repo copy (sync) and run the `tag` task (or the whole `tix-platform` Job: `tag`, `governance`, `certify` then run in order).

| Test | Run | Pass |
|---|---|---|
| M1 | `SELECT tag_name, count(*) FROM pipeline_mlb_dev.information_schema.table_tags GROUP BY tag_name ORDER BY 1;` | `data_product` 19, `product_artifact` 19, `certification_status` 19 (after `certify`), Baseball Operations 5, Customer 10, Sales 4 |
| M2 | the orphan query from the reply to Update 14 (gold or semantic objects with no `data_product` tag) | zero rows |
| M3 | `tag` task output | `applied 38 statements, 0 skipped` (19 objects x 2) |
| M4 | `readiness --live` (or the live readiness lines) | `data_product tag present: 19 of 19` and no GAP |
| M5 | Discover: the Customer domain page | it now lists the six tables in addition to the earlier four |

Note: the tag names for the domains are those Databricks created (the plan's F4 showed the exact keys). If the domain count for Customer is not 10, send me the M1 output.

## Phase 8. Operations (Update 16): certify in the live Job, a red gate, failure e-mail, the readiness task, the tighter gate

Nothing here is verified until you run it. What the sandbox proved: the YAML parses, the tests pass, and each new test fails when the code it guards is broken on purpose.
What only your workspace can show: that Free Edition accepts `email_notifications` and actually sends the mail, that `run_if: ALL_DONE` behaves as documented, and the new gate against the real `gold_publish_log`.

### 8.1 Put `certify` and `readiness` into the live `tix-platform` Job (your step)

1. Sync Update 16 to the Volume (the `sync_to_volume` task, or `py tools\sync_to_volume.py`); expect no STOPPED.
2. Jobs, `tix-platform`, the three-dot menu, **Edit as YAML**. The live Job may not have `certify` yet (Update 14). Add both blocks below at the same indent as the other tasks (directly after the `verify` task is fine; order in the file does not matter, `depends_on` does):

```yaml
        - task_key: certify
          depends_on:
            - task_key: tag
            - task_key: governance
            - task_key: verify
          spark_python_task:
            python_file: dbfs:/Volumes/pipeline_mlb_dev/governance/pipeline/run_tool.py
            parameters:
              - --code-dir
              - /Volumes/pipeline_mlb_dev/governance/pipeline/code
              - governance
              - --catalog
              - pipeline_mlb_dev
              - --pipeline-root
              - /Volumes/pipeline_mlb_dev/governance/pipeline
              - --product
              - fbl,tix
              - --certify
              - --run-id
              - "{{job.run_id}}"
              - --apply
          environment_key: Default
        - task_key: readiness
          depends_on:
            - task_key: certify
          run_if: ALL_DONE
          spark_python_task:
            python_file: dbfs:/Volumes/pipeline_mlb_dev/governance/pipeline/run_tool.py
            parameters:
              - --code-dir
              - /Volumes/pipeline_mlb_dev/governance/pipeline/code
              - readiness
              - --pipeline-root
              - /Volumes/pipeline_mlb_dev/governance/pipeline
              - --product
              - fbl,tix
              - --catalog
              - pipeline_mlb_dev
              - --live
          environment_key: Default
```

3. Add the failure e-mail at Job level (same indent as `queue:`), with the address you want:

```yaml
      email_notifications:
        on_failure:
          - you@example.com
```

4. Save. The task graph must show `certify` after `tag`, `governance` and `verify`, and `readiness` after `certify`. (Alternative to pasting: `databricks bundle deployment bind` as the header of `resources/tix_platform.job.yml` explains; pasting is simpler.) The repo file uses the address already in its workspace paths.
5. Run the Job once. Read `certify` (`applied N statements, 0 skipped`, and the gate line, which now ends with `is the latest publisher of all 14 gold tables`) and `readiness` (its `READINESS ok= gap= unknown=` line, and the live lines).

### 8.2 Prove a closed gate is red (a one-off Job)

Create the Job from `deploy/red_gate_test.job.yml` (Create job, menu, Edit as YAML, paste what is under `resources:`; set the e-mail). Name: `tix-platform-red-gate-test`. It has two tasks, `certify_red` and `readiness_after_red`. `certify_red` also re-applies the comments (idempotent); with a closed gate it certifies nothing.

Find the run ids first (the latest publisher, and its verification):

```sql
SELECT run_id, count(DISTINCT table_name) AS gold_tables, max(published_at) AS last_published
FROM pipeline_mlb_dev.governance.gold_publish_log GROUP BY run_id ORDER BY last_published DESC LIMIT 5;
SELECT run_id, count(*) AS checks, sum(CASE WHEN passed THEN 0 ELSE 1 END) AS failed
FROM pipeline_mlb_dev.governance.run_verification GROUP BY run_id ORDER BY max(verified_at) DESC LIMIT 5;
```

| Test | Run | Pass looks like | Meaning |
|---|---|---|---|
| N1 | `tix-platform` shows `certify` and `readiness` in its graph, and the Job page shows the e-mail under Notifications | yes | the live Job matches the YAML |
| N2 | a whole `tix-platform` run | all tasks green; `certify` says the gate is open and the run is the latest publisher of all 14 gold tables; `readiness` prints its report | the new gate does not block a normal run |
| N3 | `tix-platform-red-gate-test` with the default `test_run_id` (`0000000000`) | `certify_red` is RED; its output has `certification gate: CLOSED: no verification rows for run 0000000000`, `CERTIFICATION NOT APPLIED`, `FAILING ON PURPOSE`, and `applied N statements` for the comments; **`readiness_after_red` still runs** and is green; the Job as a whole is red | the closed gate is red; `run_if: ALL_DONE` works as documented |
| N4 | the same Job with `test_run_id` = an OLDER run that has passing verification rows (for example `789140845270741`) | `certify_red` RED with `CLOSED: run 789140845270741 is not the latest publisher of every gold table (re-published by another run: ...)` | the tighter gate works on your real log. If it says `no verification rows` instead, the run id is not in `run_verification` (check the second query). If it OPENS, that run really was the latest publisher: record it |
| N5 | OPTIONAL: `test_run_id` = the run id the first query shows as the latest publisher | GREEN and 19 objects certified, if that run also has verification rows. CLOSED with `no verification rows` is expected if it was a test-Job run (they do not run `verify`) | an old id is refused, the newest verified id is accepted |
| N6 | did the failure e-mail from N3 or N4 arrive? | record yes or no, and how long it took | Free Edition support for notifications. The Jobs notification page does not mention Free Edition, so this is unknown until you look |

After N3 to N6, delete the throwaway Job. If `certify_red` ever certified (N5), run the real `tix-platform` once so the metric views are re-created and certified consistently.

Trade-off of the tighter gate (designed, not proven): a manual `governance --certify` with an old run id is now refused. That is the point, because its verification no longer describes gold. To certify by hand, use the id of the run that published last, and it must also have verification rows.

## Phase 9. Update 17: probes, the Delta and lineage lab, and the incremental-load experiment

Nothing here is verified until you run it and paste the output. What the sandbox proved: the copy logic, the log rows (against a fake session), the four Job files and the new probe code's syntax; each was broken on purpose and the tests failed. What only your workspace can show: every trigger, schedule, timing, queueing and quota fact, and every new probe line.
Do Phase 8 first (this update contains Update 16 and replaces it).

### 9.0 Apply the update
1. Unzip `Databricks_17.zip`, run `py -m pytest -m "not spark"` (the newest entry in `PROJECT_CHANGES.md` says how many tests to expect), then `py tools\sync_to_volume.py --dry-run` (no STOPPED), then sync for real.
2. Re-run Phase 8 (N1 to N6) if you have not yet.

### 9.1 Stage 0: probes (about 30 minutes, no new code beyond the probe lines)
Re-run the `probe` task of `tix-platform-workspace-test` (or `run_tool.py probe --catalog pipeline_mlb_dev`) and read the NEW lines:

| Test | Probe line | Pass looks like | What it decides |
|---|---|---|---|
| T6 | `delta_describe_history_and_detail` | PASS | the lab can use `DESCRIBE HISTORY` and `DESCRIBE DETAIL` |
| T6 | `delta_timestamp_as_of_and_deep_clone` | PASS | `TIMESTAMP AS OF` and `DEEP CLONE` exist here (lab step 3) |
| T6 | `delta_change_data_feed` | PASS | change data feed and `table_changes` exist here (lab step 6) |
| T6 | `delta_check_and_not_null_constraints` | PASS, both refused | the lab's constraint step can run |
| T7 | `volume_file_rename_and_hidden_names` | PASS: rename worked and Spark read 1 row | **the drip's atomic copy works on a Volume**, and Spark ignores `.`-prefixed and `_`-prefixed files, so temporary files and receipts are never read as data. FAIL on the rename: the drip falls back to a direct copy and logs `direct` (the race then is a result, not a bug) |
| T8 | `system_table[system.access.column_lineage]` and the existing `system_table[system.access.table_lineage]` | PASS | lab step 9 part B can run; FAIL: lineage is UI-only here |
| T9 | `overwrite_publish_history_info` (INFO) | read it | the probe's overwrite as Delta recorded it: compare with `DESCRIBE HISTORY` of a gold table (lab step 1) |

Then the trigger and schedule probes. They are UI work, on a throwaway Job and a scratch folder. Create the Job `zz-trigger-probe` with ONE task: Python script, `/Volumes/pipeline_mlb_dev/governance/pipeline/run_tool.py`, parameters `--code-dir /Volumes/pipeline_mlb_dev/governance/pipeline/code readiness --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline --product fbl,tix` (report only, no catalog argument, so it is cheap). Delete the Job when you are done.

| Test | Do | Record | Per the documentation (docs.databricks.com/aws/en/jobs/file-arrival-triggers) |
|---|---|---|---|
| T1 | Add trigger > File arrival, URL `/Volumes/pipeline_mlb_dev/bronze/landing/zz_trigger_probe/` (make the folder first with `dbutils.fs.mkdirs`). Click **Test connection**, then Save | accepted or refused, the exact message | works with a Unity Catalog volume; Free Edition not stated |
| T2 | In a notebook: `dbutils.fs.put("/Volumes/pipeline_mlb_dev/bronze/landing/zz_trigger_probe/a.txt", "1", True)`. Wait 3 minutes. Then write the SAME name again with `"2"`. Wait 3 minutes | did a run start after the first write? after the overwrite? (write time and run start time each) | a new file triggers a run; **overwriting a same-name file does not**. If the second write DID fire here, record it: it would mean the snapshot files (`customer.csv`, `event.csv`) could be watched directly |
| T3 | Write `.../zz_trigger_probe/sub/b.txt` | did a run start? | subdirectories are checked recursively |
| T4 | Replace the trigger with a schedule: cron `0 0/5 * * * ?` (every 5 minutes), then try `0 * * * * ?` (every minute). Let the 5-minute one fire once, then **pause it** | accepted or the message for each; the real gap between the scheduled time and the run start | the page I read says nothing about Free Edition limits on schedules |
| T5 | = test N6 in Phase 8: did the failure e-mail arrive, and after how long? | yes or no, minutes | not stated for Free Edition |

Pass criteria for going on: T1 accepted is enough to try variant A. If T1 is refused, skip variant A and run variant B only (the schedule): that is itself the answer to "which trigger styles does Free Edition allow". If T2 shows the overwrite does not fire, the receipt design is justified (the documentation already says so).

### 9.2 The Delta and lineage lab
Follow `docs/DELTA_AND_LINEAGE_LAB.md` step by step in a notebook. Paste every output. Nothing in it touches gold, silver or the metric views except to read them. Step 10 drops the scratch schema.

### 9.3 The incremental-load experiment
Four one-off Jobs in `deploy/` (Create job > menu > Edit as YAML > paste what is under `resources:`; set your e-mail): `tix-platform-incremental-drip`, `tix-platform-incremental-pipeline-arrival`, `tix-platform-incremental-pipeline-schedule`, `tix-platform-incremental-pipeline-full`. Delete all four when done.

**What it overwrites, and what could exhaust a quota.** The drip Job wipes and refills the REAL `landing/tix` folder, and the pipeline Job rebuilds the REAL bronze, silver and gold tables from default seed-7 data. Do not run `tix-platform` while the experiment runs; run it once afterwards to put your own data back. Each fire is a full pipeline run (the `fbl` and `tix` products), and a schedule fires whether or not anything arrived. Free Edition quotas are not known to me (the limits page lists only 5 concurrent job tasks per account and one active pipeline per pipeline type). So: start with the lean pass (3 batches, 3 minutes), watch how long one pipeline run takes, pause the trigger or schedule the moment the drip ends, and do not repeat runs to "see again". The other things that could run out are SQL warehouse and compute time: each full run is the same size as a normal `tix-platform` run minus the tests and tagging.

**Order**
1. **Variant A, lean (file arrival), about 15 minutes.** Run `tix-platform-incremental-drip` with `wait_minutes` = 3, `last_batch` = 3, `test_id` = `inc_a`. When its task `init_receipts` is green (the folder `landing/tix/_receipts` now exists), **unpause the trigger** of `tix-platform-incremental-pipeline-arrival` (Job page > Schedules & Triggers > resume). Leave the drip to finish. When the last pipeline run has completed, **pause the trigger again**. Record whether each batch started a run, and whether any run was queued or skipped.
2. **Variant B, lean (schedule), about 15 minutes.** Run the drip Job again with `test_id` = `inc_b` (it resets the landing folder and replays), and resume the schedule of `tix-platform-incremental-pipeline-schedule` at the same moment you start it. **Pause it** when the last delivery's run is done. A fire during a run should queue (unverified); idle fires are the cost of a schedule.
3. **Final state, full variant, once.** Run the drip Job with `wait_minutes` = 2, `last_batch` = 6, `test_id` = `inc_f` (about 12 minutes; no trigger on), wait until it has finished, then run `tix-platform-incremental-pipeline-full` once by hand. While it runs, from a notebook, every 20 to 30 seconds:
   `SELECT tag_name, count(*) AS n FROM pipeline_mlb_dev.information_schema.table_tags GROUP BY tag_name ORDER BY 1;` The metric views lose their tags when `pipeline` re-creates them and get them back at `tag` and `certify`: write down the times and counts. Also ask Genie One "What is total earnings?" at three moments (before, during, after) and record each answer.
4. **Golden check, manual, once, after step 3.** One-off task (Python script, same path and `--code-dir` as the other tools): `verify --catalog pipeline_mlb_dev --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline --run-id <run id of the pipeline task of the step 3 run> --product fbl,tix --fixture seed7`. In-run `verify` stays generic on purpose: an early run would fail the fixture for good reasons.
5. **Put your data back:** run `tix-platform` once, then delete the four Jobs and `zz-trigger-probe`.

**Expected landed rows (sandbox, from the generator, seed 7)**, to compare with bronze `ticket_transaction` after each batch (bronze keeps every delivered row, so these are exact; gold has fewer because silver dedupes and quarantines):

| Batches delivered | 0 | 0..1 | 0..2 | 0..3 | 0..4 | 0..5 | 0..6 |
|---|---|---|---|---|---|---|---|
| `ticket_transaction` rows in landing | 2026 | 2096 | 2174 | 2237 | 2303 | 2379 | 2452 |
| `customer.csv` rows (a snapshot: replaced, not added) | 324 | 324 | 324 | 324 | 324 | 324 | 325 |

The final gold numbers are in `tests/golden/golden.json` (for example `tix_fact_ticket_transfer` 2319 rows, `fee_total` 26846.06); that is what `--fixture seed7` checks.

### 9.4 The report (run after each experiment; replace the test id and the window)
Clock note: `delivered_at` is the Spark clock (`current_timestamp()`); `published_at` in `gold_publish_log` is written from Python `datetime.now()` on the driver. If a latency comes out NEGATIVE, that is clock or time-zone skew between the two, not a miracle: say so and compare relative gaps instead.
```sql
-- R1: deliveries
SELECT batch, delivered_at, files_copied, files_replaced, bytes, method, copy_seconds
FROM pipeline_mlb_dev.governance.incremental_test_log WHERE test_id = 'inc_a' ORDER BY batch;

-- R2: pipeline runs in the window (duration of each run)
SELECT run_id, min(started_at) AS started, max(ended_at) AS ended,
       round((unix_millis(max(ended_at)) - unix_millis(min(started_at))) / 1000) AS seconds
FROM pipeline_mlb_dev.governance.pipeline_step_log
WHERE started_at >= (SELECT min(delivered_at) - INTERVAL 20 MINUTES FROM pipeline_mlb_dev.governance.incremental_test_log WHERE test_id = 'inc_a')
GROUP BY run_id ORDER BY started;

-- R3: delivery to the first run that started after it, and to that run's last gold publish (latency per batch)
WITH d AS (SELECT batch, delivered_at FROM pipeline_mlb_dev.governance.incremental_test_log WHERE test_id = 'inc_a'),
runs AS (SELECT run_id, min(started_at) AS started, max(ended_at) AS ended FROM pipeline_mlb_dev.governance.pipeline_step_log GROUP BY run_id),
pub AS (SELECT run_id, max(published_at) AS last_pub FROM pipeline_mlb_dev.governance.gold_publish_log GROUP BY run_id)
SELECT batch, delivered_at, run_id, started, last_pub,
       round((unix_millis(started) - unix_millis(delivered_at)) / 1000) AS delivery_to_run_start_s,
       round((unix_millis(last_pub) - unix_millis(delivered_at)) / 1000) AS delivery_to_publish_s
FROM (SELECT d.batch, d.delivered_at, r.run_id, r.started, p.last_pub,
             row_number() OVER (PARTITION BY d.batch ORDER BY r.started) AS rn
      FROM d JOIN runs r ON r.started >= d.delivered_at LEFT JOIN pub p ON p.run_id = r.run_id) WHERE rn = 1 ORDER BY batch;

-- R4: runs that were already running when a delivery finished (they may have read the batch partly or not at all)
SELECT d.batch, r.run_id, r.started, r.ended
FROM (SELECT batch, delivered_at FROM pipeline_mlb_dev.governance.incremental_test_log WHERE test_id = 'inc_a') d
JOIN (SELECT run_id, min(started_at) AS started, max(ended_at) AS ended FROM pipeline_mlb_dev.governance.pipeline_step_log GROUP BY run_id) r
  ON d.delivered_at BETWEEN r.started AND r.ended ORDER BY d.batch;

-- R5: gold rows per run (compare with a one-shot full load: the last run must equal tests/golden/golden.json)
SELECT run_id, table_name, rows_out FROM pipeline_mlb_dev.governance.dq_table_stats
WHERE layer = 'gold' AND table_name IN ('tix_fact_ticket_transfer', 'fact_ticket_transfer') ORDER BY run_id;
```
(If R5 returns nothing, run `SELECT DISTINCT layer, table_name FROM pipeline_mlb_dev.governance.dq_table_stats WHERE layer = 'gold'` and use the real name.) Also copy from the Jobs UI the start and duration of every run of each pipeline Job: it is the second source for R2, and the only one for runs that were queued before they started.

What to bring back: R1 to R5 for `inc_a`, `inc_b` and `inc_f`; the Job run list of each pipeline Job (start, duration, status, queued or not); the T1 to T5 notes; the flicker counts; the three Genie answers; the manual golden check output; and which of the two triggers fired for which batch. I will turn that into `docs/INCREMENTAL_TEST.md` section 3 ("What we measured").

## Phase 10. Update 18: does the publish now keep the column comments? (the check for the staging-comments fix)

**The problem it fixes** (shown in your workspace on 2026-12-08, see `docs/PROJECT_CHANGES.md` Update 18): every gold publish wiped the column comments, and they came back only when the `governance` task ran later. **The fix:** the publish attaches the contract's column comments to the DataFrame it writes, reads the table back, and repairs anything missing. **What the sandbox proved:** the logic, against fakes that behave like Spark where it matters (a replace keeps only the comments in the incoming frame), with every part broken on purpose. **What only your workspace can prove:** that real Delta keeps comments that are attached this way. This phase is that proof. About 40 minutes, mostly Job time. Nothing here is destructive.

The reliable measurement is this query. Save it, you will run it three times:
```sql
SELECT table_name, count(*) AS columns,
       sum(CASE WHEN comment IS NULL OR comment = '' THEN 1 ELSE 0 END) AS without_comment
FROM pipeline_mlb_dev.information_schema.columns
WHERE table_schema = 'gold'
GROUP BY table_name ORDER BY table_name;
```
(14 rows, 150 columns in total. `without_comment` is the number that matters. If this returns tables outside the 14, ignore them.)

**Step 1. The control, BEFORE you apply Update 18 (recommended, 15 minutes).** It shows the problem in your own workspace with the code you have now, which is better evidence than my reading of the history.
1. With Update 17a still synced, run the one-off Job `tix-platform-workspace-test` (leave `verify_run_id` blank). Its `pipeline_rerun` task is a pipeline run with NO `governance` task after it, and nothing else in that Job writes comments.
2. When it has finished, run the query above and `SELECT version, timestamp, operation FROM (DESCRIBE HISTORY pipeline_mlb_dev.gold.tix_dim_event) ORDER BY version DESC LIMIT 5;`
3. **Expected if my diagnosis holds:** `without_comment` equals `columns` for every table (150 in total), and the newest version is `CREATE OR REPLACE TABLE AS SELECT`. **If instead the tables still have their comments, STOP and send me both results:** the diagnosis would be incomplete and the fix would be solving the wrong thing.
4. Run the `tix-platform` Job once (or just its `governance` task) to put the comments back before going on.

**Step 2. Apply Update 18.** Unzip `Databricks_18.zip`, `py -m pytest -m "not spark"` (the count is in the newest `PROJECT_CHANGES.md` entry), then sync (`sync_to_volume`, no STOPPED). The next run of `lakehouse_tests` should show the same numbers as before: the new tests are Tier A and are not selected there.

**Step 3. The same pipeline-only run, now with the fix.** Run `tix-platform-workspace-test` again. Open the output of its `pipeline_rerun` task and find the lines from the gold publish step. Each of the 14 tables should print one line like:

`published gold.tix_dim_event: 48 rows; column comments carried through the replace 12/12`

| What you see | What it means | What to do |
|---|---|---|
| `carried through the replace N/N` on all 14 tables | real Delta keeps comments attached to the published DataFrame: the fix works by the clean route | go on to step 4 |
| `carried 0/12, REPAIRED 12 with COMMENT ON COLUMN (the carry did not work for them)` | the carry does not take on this engine, but the safety net wrote the comments: end state is right, the fix is no better than `governance` | send me the lines; I will change the approach (write the comments on the staging table instead) |
| `FAILED n` or a line naming a column | some comments could not be written | send me the lines |
| the lines are missing | the new code did not run: the sync did not reach the Volume | re-sync and check `VERSION.json` |

**Step 4. Measure.** Run the query again. **Pass:** `without_comment` is 0 for all 14 tables, right after a run that had no `governance` task. Then `SELECT version, timestamp, operation FROM (DESCRIBE HISTORY pipeline_mlb_dev.gold.tix_dim_event) ORDER BY version DESC LIMIT 5;` **Pass (clean route):** the newest commit is the `CREATE OR REPLACE TABLE AS SELECT` and there are no `CHANGE COLUMN` commits after it. (Under the repair route you would see about 12 `CHANGE COLUMN` commits seconds after the replace instead.)
Also check the table comments are intact: `SELECT table_name, comment FROM pipeline_mlb_dev.information_schema.tables WHERE table_schema = 'gold' ORDER BY 1;` (14 non-empty comments; the fix does not touch them, the replace keeps the existing one).

**Step 5. The normal Job.** Run `tix-platform` once. Expect: all tasks green; `governance` `applied 183 statements, 0 skipped` (or 164 without the certify tasks), `certify` open for this run, `readiness` with no new GAP. Compare the duration of the `pipeline` task with an earlier run: the publish now reads each table back, so a small increase is expected; send both numbers.

**Results (fill in and bring back)**
| Test | Result |
|---|---|
| P1 control: `without_comment` per table before the fix (total, and the newest history operation) | |
| P2 Update 18 applied, `lakehouse_tests` numbers | |
| P3 the 14 publish lines (carried / REPAIRED / FAILED) | |
| P4 `without_comment` after the pipeline-only run (total) and the history top 5 | |
| P5 table comments intact (count of non-empty) | |
| P6 full `tix-platform` run: governance, certify, readiness, pipeline duration before and after | |

## Results sheet (copy this, fill it in, bring it back)

Rows already known are filled in from the first session; change them if a later run disagrees.

| Test | PASS / FAIL / N/A | Notes (paste the exact message for any FAIL) |
|---|---|---|
| A1 lakehouse_tests count | PASS | 13 passed |
| A2 pipeline | PASS | |
| A3 metric views created with new comments | PASS | |
| A4 tag (applied / skipped) | PASS | 26 applied, 0 skipped (after the Update 11 fix) |
| A5 governance (applied / skipped) | PASS | 164 statements |
| A6 verify | PASS | 8 of 8 generic checks; no --fixture by decision (Update 14) |
| B1 metric_view_with_measure | PASS | |
| B2 measure_return_types | INFO | decimal(22,2) and bigint |
| B3 comments_survive overwrite | FAIL | the probe says an overwrite drops column comments, and the real publish does too (history, 2026-12-08); fixed in Update 18 |
| B4 certification_tag_syntax | PASS | |
| B5 row filter / column mask | PASS | |
| B6 the two tag statement forms | PASS | tag task applied 26, 0 skipped with the two statements per object |
| C1 readiness static | PASS | ok=9 gap=0 unknown=2 |
| C2 readiness live (before) | GAP, explained | 6 tables are in no data product |
| D readiness live after publish | PASS (reading doubtful) | gold WAS re-published (log); 218 of 218 column comments were read, which `DESCRIBE HISTORY` later contradicted for the publish itself; the metric views lost their tags. Re-checked in Phase 10 |
| E1 certify dry run (open/CLOSED) | PASS | open with run id 789140845270741 |
| E2 certify applied | PASS | 183 statements, 0 skipped |
| E3 certified count | PASS | 19 (14 gold + 5 metric views) |
| F1 Discover / Create domain visible | PASS | Baseball Operations exists |
| F2 governed tag created | PASS | one 409 'governed tag already exists' on a retry after a rate-limit error |
| F3 data_platform domain | | |
| F4 subdomain tag is exactly sales/ledger | | |
| F5 other domains + tag task skipped 0 | PASS | data_product 13, product_artifact 13, certification 19; Baseball Operations 5, Customer 4, Sales 4 |
| F6 domains with no assets | EXPECTED | only the domains that own a data product carry tags; the 6 orphan tables carry none |
| G1 Bulk import offered | PASS | only from Discover, Pages, Create page, Genie Code |
| G2 import fidelity per domain | REPORTED PASS | no output pasted |
| G3 Pages state after import | Published | the first import came out Published |
| G4 baseball_operations compared with its file | REPORTED PASS | no output pasted |
| G5 Genie One cites a Page | PASS | after the domain was published |
| H1 home runs | | |
| H2 total earnings | | |
| H3 conversion rate + Page matches | | |
| H4 closed sales now | | |
| I1 domains API (optional) | | |
| J1 Ontology snippet shown | | |
| J2 corrected description used | | |
| K1 Page canary (control / after) | CONTROL PASS | control: 'could not find any information about a zorblat index'. After: not stated; K7 passing implies it |
| K2 comment canary (control / after) | INCONCLUSIVE | Genie One could not find the table; see the K2 note |
| K3 certification canary (before: a/b picks, after: a/b picks) | INCONCLUSIVE | Genie One could not find the tables |
| K4 synonym BA | PASS | matched .258 |
| K5 invented term (glorp) | PASS | it said it could not find it |
| K6 domain mentioned | PASS |  |
| K7 minutes until a changed Page shows | PASS | minutes not recorded |
| Canary cleanup done (tables dropped, Page deleted) | DONE | reported 2026-12-08 |
| M1 to M5 orphan tables assigned and tagged | | |
| N1 live Job has certify and readiness | | |
| N2 whole Job green, gate open for the latest publisher | | |
| N3 closed gate (wrong id) is red, readiness still runs | | |
| N4 older real run id refused as not the latest publisher | | |
| N5 latest publisher id accepted (optional) | | |
| N6 failure e-mail arrived on Free Edition | | |
| T1 file arrival trigger accepted on a Volume | | |
| T2 overwritten same-name file fires a run? | | the documentation says no |
| T3 file in a subfolder fires a run? | | the documentation says yes |
| T4 shortest schedule accepted (5 min / 1 min) | | |
| T5 = N6 failure e-mail | | |
| T6 the four Delta probe lines | | |
| T7 volume_file_rename_and_hidden_names | | |
| T8 column_lineage / table_lineage readable | | |
| T9 overwrite_publish_history_info line | | |
| Lab steps 1 to 10 (paste each) | | |
| IA arrival variant: runs per batch, queued or not | | |
| IB schedule variant: idle fires, queued or not | | |
| IF full run: flicker counts, three Genie answers | | |
| Golden check after batch 6 (`--fixture seed7`) | | |

Also bring: the `READINESS ok= gap= unknown=` line from C1, C2 and D, the run id, whether Genie One shows Thinking steps or a Genie Ontology panel, and whether Free Edition showed anything labelled Domains, Pages or Ontology.
