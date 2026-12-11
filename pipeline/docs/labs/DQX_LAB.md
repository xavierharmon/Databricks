# Track D: DQX with our ODCS contracts

DQX is a Databricks Labs library (not a formally supported product) that turns checks into row-level flags. It can read an ODCS v3.x data contract and generate its own rules from it. This lab finds out, with evidence, what it does with OUR contracts, what it can and cannot replace, and whether it runs on Free Edition.

Tags: **sandbox** (Linux run on a copy of this repo with DQX 0.17.2, datacontract-cli 1.2.12, pyspark 3.5.1, a mocked workspace client), **docs** (`databrickslabs.github.io/dqx`), **designed, not proven** (nothing has run it in your workspace). **Nothing in this lab is verified in your workspace yet.**

## 1. Why this track, and why first

DQX needs nothing from the Genie track, and it uses no Genie quota. It checks data against the contract; a Genie benchmark assumes the gold tables are right, so a second data engine tells you how far to trust the reference SQL. Do D0 first (30 minutes): if `pip` cannot reach PyPI on Free Edition, the rest of the track waits.

## 2. What the sandbox already shows

| Question | Result (sandbox) |
|---|---|
| Does an official ODCS validator accept our contracts? | **Yes.** Sandbox: all 54 pass `datacontract lint`. **Your workspace (D2): 51 of 51 non-Lahman pass**, the team contract "valid against ODCS v3.1.0". This closes the "never validated with an official tool" gap |
| Does DQX 0.17.2 read `apiVersion: v3.1.0`? | Yes (it logged "Parsing ODCS v3.x contract ... (API v3.1.0)") |
| How many of the 51 non-Lahman contracts generate rules? | **46 generate, 5 fail.** The five are the semantic contracts: `InvalidPhysicalTypeError`, a property has no `physicalType` |
| What is generated? | 46 `has_valid_schema` + 368 `is_not_null` + 19 `sql_query`. **No explicit rules, no `is_unique`** |
| Where do the 19 `sql_query` rules come from? | Our `rowCount` library metric (`mustBeGreaterThan: 0`) on the source contracts: our own standard-ODCS entries that DQX understands |
| What happens to our own rules? | They are **skipped with a WARNING per rule** that names its description ("engine 'fbl-dq-engine' is not supported; only engine: dqx is supported"); generation continues. Your D3 output shows 8 skipped for the team contract. Sandbox: 150 skipped over the 46 contracts that generate, all `fbl-dq-engine`. The 23 `fbl-semantic-checks` entries are in the 5 semantic contracts that fail before that point |
| Does `required: true` mean the same in both? | **No.** In our source contracts it means "column present in the file". DQX reads it as "not null". Eleven source columns have a silver twin with `required: false` (for example `nickname`, `mascot`); on the seed-7 bronze data DQX flags 39 of 42 player rows on `nickname` alone |
| DQX versus our quarantine on bronze (seed 7) | team: DQX 6, ours 8, overlap 5. player: DQX 39, ours 13, overlap 13. batting: DQX 0, ours 31. Our counts include auto-corrected and warning rows |
| Can an explicit `engine: dqx` rule be added? | Yes, in a copy: 8 rules become 9 with one `explicit`, and the copy still lints clean |
| What does `split` do with a `warn` row? | A warning-only row **stays in the good frame and is also returned in the bad frame** (bad = any error or warning; good = no error). Seen in your workspace (D1) and the sandbox. My first version of this row said the warning row left the good frame: wrong, corrected |
| Does DQX notice schema drift? | A renamed column made `has_valid_schema` flag all 2,319 rows (dataset-level check, no exception) |
| Does DQX notice a negative fee and a duplicate id from generated rules alone? | **No** (0 rows flagged). With two hand-written rules (`is_not_less_than`, `is_unique`): 2 rows |

## 3. What DQX would and would not replace

Short version: at most, the flag-only part of `src/lib/dq_engine.py` (about 235 lines of the 2,547 in the runner, stages and `src/lib`). Not the contracts, lint, registry, planner, write-audit-publish, semantic checks, governance or the actions `dedupe`, `standardize` and `fix`. Details are in section 5 and in the reply that accompanied this plan.

## 4. The steps

Order: D0, D1, D2, D3, D4, D5, D6. D7 belongs to Track J.

| Step | Notebook | What you do | Prediction to write down first | Pass | Fail or other |
|---|---|---|---|---|---|
| D0 | `dqx/D0_install_and_import.py` | `%pip install 'databricks-labs-dqx[datacontract]'` on serverless, restart, import | Will pip reach PyPI from Free Edition? | `IMPORT OK` and four versions | pip error: paste it. Free Edition limits outbound access to trusted domains `[docs]` |
| D1 | `D1_hello_dqx.py` | Two hand-written checks on three rows | Which rows are good, which bad, where do warnings go? | Output matches the answers cell | Another DQX version behaves differently: record it |
| D2 | `D2_lint_the_contract.py` | Copy one contract to the lab folder, run the official linter on it and on all | Will ODCS 3.1.0 be accepted? How many of 51? | 51 of 51 (your workspace) | Paste each message |
| D3 | `D3_generate_rules.py` | Generate rules for the team contract, then for every contract | How many rules, which types, any from our engine, any uniqueness? | 8 rules (1 schema, 7 predefined), 46 of 51 contracts generate | A different count or a crash: paste it |
| D4 | `D4_apply_to_bronze.py` | Apply the source-contract rules to bronze team, player, batting and compare with `governance.dq_quarantine`. List the `required` mismatches | Will DQX flag more or fewer rows than we quarantine? What will it do with `nickname`? | Table close to the sandbox table; 11 mismatches | Different numbers: paste both lists |
| D5 | `D5_coverage_map.py` | Count our rule families, list DQX check functions, fill section 5 | none (this is reading) | A completed table | |
| D6 | `D6_explicit_rule.py` | Add one `engine: dqx` rule to a COPY and regenerate | Does it appear, do the others change, does lint pass? | 8 to 9, one `explicit`, lint passed | Paste the lists |
| D7 | `D7_catch_matrix_dqx.py` | See `CATCH_MATRIX_LAB.md` | per the notebook | | |

**Parked on purpose:** installing DQX as a workspace tool (`databricks labs install dqx`, needs the CLI) and DQX Studio (needs Lakebase, a service principal, user token passthrough and a Marketplace install; Free Edition limits Apps). Revisit only if D0 to D6 teach enough to want them.

## 5. Coverage map (fill the last column from D5 and the DQX check reference)

Counts are rule entries across the non-Lahman contracts (sandbox).

| Our rule family | Count | Candidate DQX function (names exist in 0.17.2) | Our action | DQX can do the action? | Same / partial / none (you decide) |
|---|---|---|---|---|---|
| referential | 20 | `foreign_key` | quarantine / fail | flag: yes | |
| custom | 19 | `sql_expression`, `sql_query` | mixed | case by case | |
| allowed_values | 18 | `is_in_list`, `is_not_null_and_is_in_list`, `regex_match` | quarantine / standardize | flag: yes | |
| exact_duplicate | 16 | `is_unique` over all columns detects only | dedupe | **no** | |
| not_null + no_nulls | 16 + 14 | `is_not_null`, `is_not_null_and_not_empty` | quarantine / fail | flag: yes | |
| unique + unique_strict | 14 + 15 | `is_unique` | quarantine / fail | flag: yes | |
| range | 11 | `is_in_range`, `is_not_in_range` | quarantine / fail | flag: yes | |
| sql_audit | 3 | `sql_query` | audit | likely | |
| standardized | 3 | `has_valid_string_case` detects only | standardize | **no** | |
| join_check | 1 | `foreign_key` or `sql_query` | quarantine | likely | |
| fbl-semantic-checks | 23 | none | | **no** | |

Actions on our rules: quarantine 95, fail 35, dedupe 16, standardize 3, warn 1.

## 6. Exit questions

1. Does the library install and run on Free Edition?
2. Does our ODCS 3.1 contract pass an official linter? (Yes: 51 of 51 in your workspace.)
3. Which of our rules does DQX generate unchanged, and which need an `engine: dqx` rewrite?
4. On the same dirty data, where do DQX and our engine agree and disagree, and why? (Start with `required`.)
5. Which actions have no DQX equivalent? (Sandbox expectation: `dedupe`, `standardize`, `fix`.)

## 7. Things to decide after the lab (do not decide before)

* Whether `required: true` in source contracts should keep its "present in the file" meaning (then DQX must not read it) or be replaced by a custom property. Changing it is a contract change: lint, version bump, `docs/DATA_CONTRACTS.md`.
* Whether the semantic contracts should get `physicalType` (then they would generate schema rules) or be excluded from DQX.
* Whether to run DQX beside our engine as a second opinion, replace only the flag-only rules, or leave it as a learning tool.

## 8. Results sheet

| Step | PASS / FAIL / N/A | Paste |
|---|---|---|
| D0 install, four versions | PASS | DQX 0.17.2, datacontract-cli 1.2.12, sdk 0.122.0, pyspark 4.3.0.dev0 (Spark Connect) |
| D1 output | PASS | warning-only row is in BOTH frames |
| D2 lint, X of 51 | PASS | 51 of 51 (workspace) |
| D3 team rules, then totals | PASS | 8 rules (1 schema, 7 predefined); 46 generate, 5 fail; 46 / 368 / 19: identical to the sandbox |
| D4 summary table and mismatch count | | |
| D5 completed section 5 | | |
| D6 before and after | | |
