# Track G: Genie Agents and benchmarks

Companion to `genie/Genie_benchmarks_primer.md` (the vocabulary, the failure taxonomy, the design rules). This lab is the hands-on part: the question set, the order of steps, what a pass and a fail look like.

Tags: **docs** (Databricks documentation: genie-agents/monitor, the evaluation API reference), **community**, **sandbox**, **designed, not proven**. **Nothing in this lab is verified in your workspace yet.** You reported seeing "Genie Agents" under Analytics; nothing else is known.

## 1. What is already proven (sandbox)

The reference SQL was checked against a local run of the real pipeline on the seed-7 fixture (batches 0 to 6), which reproduces the golden numbers (2,319 ledger rows, fee revenue 26,846.06, owned-inventory profit 3,112.75, closed 620 ever and 619 now, 6,302 hits in 24,444 at bats, 808 home runs, 31 players).

* All 23 groups with reference SQL run and return the columns named in `expected_columns`.
* Selected seed-7 results (only valid if you ran the DEFAULT generator; your Job's `generate` uses other settings for tix, so tix numbers in your workspace will differ):

| Group | Question (first phrasing) | Reference result on seed 7 |
|---|---|---|
| S1 | total earnings | 29,958.81 |
| S2 | fee revenue per sale type | buyback 0.00, company_resale 1,765.60, primary 16,411.17, resale 8,669.29 |
| S3 | ticket sales | 2,319 |
| S6 | fee revenue by sport | baseball 7,289.02, basketball 6,083.39, football 6,468.17, none (concerts) 7,005.48 |
| I1 | closed sales now | 619 (recomputed from net_paid and total_amount, equals the precomputed flag) |
| I2 | closed sales ever | 620 |
| E1 | conversion rate | 0.745 |
| E3 | purchases by saw price drop | no 732, yes 425 |
| B1 | batting average | 0.2578 |
| B4 | team with most home runs | Redrock Coyotes 150 (next 112: no tie) |
| R3 | average player weight | 225.39 (31 players, includes the 900 lb outlier) |

* **A trap found while building the set:** conversion for "journeys that saw a price drop" is exactly 100 percent on seed 7, because `saw_price_drop` is always `no` for non-buyers (the view comment says so). So "conversion by price drop" is meaningless by construction; E3 asks for purchases instead, and E5 is an ambiguous question whose good answer explains this.

Not proven: everything on Databricks (the `MEASURE()` side, the Agent, the Benchmarks tab, the API).

## 2. The question set (`genie/questions.csv`)

59 questions in 28 groups. Columns: `id`, `group`, `phrasing`, `question`, `kind` (answerable, edge, ambiguous, unanswerable), `view`, `tier`, `split`, `gold_sql`, `measure_sql`, `expected_columns`, `evaluation_note`, `failure_mode`, `seed7_result`. SQL uses `{{catalog}}` (replace with `pipeline_mlb_dev`).

| | Count |
|---|---|
| Core tier (all practice) | 23 questions in 10 groups |
| Extended practice | 18 |
| Extended **exam** (hold back: do not tune against these) | 18 |
| With reference SQL | 23 groups |
| Without reference SQL (manual review or Agent mode with the evaluation note) | 5 groups: ambiguous A1, A2, E5; unanswerable U1, U2 |

Design rules the set follows (from the primer): 2 to 3 phrasings per group; reference SQL written from the Page and measure definitions against the **gold tables** (never copied from a view, never `MEASURE()`); `measure_sql` is a separate companion; no hard-coded numbers; I1 recomputes the closed-sale rule instead of reading the flag (I2 cannot, and says so); questions that should NOT get a number are included; the term "glorp" is the invented one.

`tests/test_labs.py` checks the CSV is well formed and that no reference SQL uses `MEASURE()` or a hard-coded result. `tests/test_labs_spark.py` runs every reference SQL against empty tables with the real gold schemas.

## 3. The steps

Predict before every step. Order: G0, G1, G2, G3, G4, G5, G6.

| Step | What you do | Prediction | Pass | Fail or other (paste) |
|---|---|---|---|---|
| **G0** Availability | Analytics, **Genie Agents**, create one (name it `zz catch test` or similar). Note the tabs near the top: is there **Benchmarks**? What can you add under Configure? | Will the Benchmarks tab exist on Free Edition? | Tab visible, **Add benchmark** works | Missing tab or a restriction message: word for word |
| **G1** Agent over one view | Add only `semantic.mv_sales`. Ask "What is total earnings?" and click **Show code** | Will it use `MEASURE()` or a base table? | An answer with SQL | "no table found", a rate limit, or an error about metric views (unverified that Agents accept them) |
| **G2** Prepare | Upload `questions.csv` to the Volume lab folder, run `genie/G2_gold_vs_measure.py` | How many of the 23 groups MATCH? | All MATCH, or each MISMATCH explained | A MISMATCH is the view or the SQL: decide which first |
| **G3** Three questions | Add S1-1, S2-1, S3-1 as benchmarks (paste the SQL from G2's last cell into **SQL Answer**, click **Run** to see its result). **Run benchmarks** | Which of the three might fail, and with which reason? | Evaluations tab shows accuracy and per-question model output beside ground truth | Run stuck on RUNNING or a quota message |
| **G4** Core set, 3 runs | Add the other core questions (23 in total). Run all three times, spaced out | Which questions will flip between runs? | You can name always-Good, sometimes-Good, never-Good | Quota stops the run: record how far it got |
| **G5** Genie One comparison | Ask the same core questions in Genie One (new chat each time, 3 repeats). Record the number, and whether the answer cites a metric view, a Page or a table | Will Genie One agree with the Agent? | A table: Agent versus Genie One | |
| **G6** Log | `genie/G6_eval_api_and_log.py` with the space id. Reads runs and appends them to a CSV | Is the API available to you? | Rows appended | HTTP status and message |

Click paths and labels are from the documentation (Benchmarks, Add benchmark, SQL Answer, Run benchmarks, Evaluations). I have not seen your UI.

## 4. Rules for a trustworthy run

* **Hold the exam set out.** Tune comments, synonyms and instructions against the 23 core and 18 extended-practice questions; run the 18 exam questions only to measure.
* **Fix the cause, never the gold SQL.** If a question fails, read the reason (primer section 4), classify it (Genie error, gold SQL error, data changed, ambiguous question), fix the comment, synonym, Page or instruction, then re-run the whole set.
* **Do not run during a pipeline run.** The pipeline replaces gold tables; the reference SQL could see a half-replaced table (`EMPTY_GOOD_SQL`).
* **Do not add benchmark SQL as example SQL.**
* **Quota:** a community post says about 20 questions a minute in the UI and about 5 a minute through the API on the free tier. A 23-question core set run 3 times is 69 questions. Not documentation: stop at the first rate-limit message and paste it.
* **Small sets are noisy:** one question in 23 is about 4 points.

## 5. What to read in the results

| Result | Meaning |
|---|---|
| Good on all 3 repeats | the Agent handles this question |
| Sometimes Bad | non-determinism: look at the generated SQL of the Bad runs |
| Always Bad with `SINGLE_CELL_DIFFERENCE` | wrong measure or wrong filter: compare the generated SQL with the view |
| Always Bad with `RESULT_EXTRA_COLUMNS` | a helpful answer with extra columns, scored Bad by design (docs); decide whether the benchmark should change its expected columns |
| Good although the number is slightly different | the 4-significant-digit tolerance hid a small error: compare the numbers by hand |
| Needs review | no reference SQL: judge it yourself against `evaluation_note` |

## 6. Scratch Agents for Track J

J1 and J3 ask for a scratch Agent whose only source is a scratch view in `zz_lab`. Create it after the real Agent is working (G1 to G4), name it with a `zz` prefix, and delete it at the end.

## 7. Exit questions

1. Is the Benchmarks tab available on Free Edition, and does an Agent accept a metric view as a source?
2. How often do answers flip between runs?
3. Which failure reasons appear for our questions?
4. Does an Agent benchmark agree with Genie One for the same questions? Does an Agent see Pages, domains and certification?
5. Does a metadata change reach the Agent (G5 and Track J, J5)?

## 8. Results sheet

| Step | PASS / FAIL / N/A | Paste |
|---|---|---|
| G0 tabs seen | | |
| G1 generated SQL and number | | |
| G2 groups MATCH of 23 | | |
| G3 accuracy and reasons | | |
| G4 per-question flips | | |
| G5 Agent versus Genie One | | |
| G6 API status and rows | | |
