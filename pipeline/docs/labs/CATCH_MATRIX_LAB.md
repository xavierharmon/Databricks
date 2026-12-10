# Track J: the catch matrix (which tool notices which mistake?)

Break one thing at a time on a **scratch copy** and record who notices. The point is not to rank the tools: it is to see that they guard different layers (data, definition, interpretation).

Tags: **sandbox** (a local simulation for the DQX side), **designed, not proven** (everything on Databricks). **Nothing here is verified in your workspace yet.**

## 1. Preconditions

* D3 works (DQX generates rules) and G1/G3 work (an Agent answers and a benchmark runs).
* No `tix-platform` Job run in progress.
* You will create `pipeline_mlb_dev.zz_lab` and drop it at the end. Everything writes only there (`tests/test_labs.py` enforces this for the SQL files).

## 2. Run order

| Step | File | What it does |
|---|---|---|
| J0 | `catch_matrix/J0_setup.sql` | creates `zz_lab`, copies two gold tables |
| J1 | `J1_broken_view.sql` | a scratch metric view whose `total_earnings` forgets the owned-inventory profit |
| J2 | `J2_bad_data.sql` | a negative fee and a duplicated transaction in the scratch copy |
| D7 | `dqx/D7_catch_matrix_dqx.py` | DQX on the J2 copy and on J4's renamed table |
| J3 | `J3_misleading_comment.sql` | a view whose comment and synonyms lie but whose arithmetic is self-consistent |
| J4 | `J4_renamed_column.sql` | `fee_total` renamed `fees_total` |
| J5 | `J5_description_flow.sql` | a description change: where does it show? |
| J9 | `J9_cleanup.sql` | drops `zz_lab` |

## 3. Predict, then run, then fill in

Write yes / no / maybe in every cell BEFORE running. The "Expected" column is my reasoning or a sandbox simulation, not an observation in your workspace.

| Defect | Reconcile-style check or `exprHash` of a semantic contract | Our DQ rules and gold audits | DQX | Genie benchmark (S1 or the relevant group) |
|---|---|---|---|---|
| **J1** wrong formula in a view | **Expected yes** (difference = minus the profit; designed, not proven) | no (data is fine) | no | **Expected yes** if the scratch Agent's only source is the broken view |
| **J2** negative fee and a duplicate id | no (the view agrees with the bad table) | would catch in a real pipeline run on the staged table; it does not read the copy | generated rules only: **0 flagged**; with two hand rules: **2 flagged** (sandbox) | no (the reference SQL reads the same bad table) |
| **J3** misleading comment and synonyms | no | no | no | **Expected yes** on "earnings" questions (Genie follows the comment; the reference SQL says fees plus profit) |
| **J4** renamed column | the view fails to compile or query, and a contract conformance check would fail on the real table | schema conformance would fail in a real run | `has_valid_schema` flags **all 2,319 rows** (sandbox) | maybe: depends on whether Genie sees the old or a broken view |
| **J5** a description change | no | no | rules do not change (descriptions generate none) | depends on whether the Agent reads Unity Catalog comments or its own descriptions: that is the finding |

## 4. What each result teaches

* **J1** shows why a benchmark's reference SQL must read the gold table and not the view: with `MEASURE()` as the reference it would agree with the broken view and pass.
* **J2** shows what generated DQX rules do not cover: values and uniqueness. Everything beyond not-null and schema must be written as an explicit rule (D6).
* **J3** is the case only a question-level test can see: data and definition are fine, the words are wrong.
* **J4** shows that schema checks are cheap and loud, and that DQX's schema rule reports every row.
* **J5** tells you which copy of a description each tool reads.

## 5. Clean up

Run `J9_cleanup.sql`, delete the scratch Agents by hand, and confirm `SHOW SCHEMAS IN pipeline_mlb_dev` no longer lists `zz_lab`.

## 6. Results sheet

| Defect | Our checks | DQX | Genie benchmark | Surprise |
|---|---|---|---|---|
| J1 | | | | |
| J2 | | | | |
| J3 | | | | |
| J4 | | | | |
| J5 | | | | |
