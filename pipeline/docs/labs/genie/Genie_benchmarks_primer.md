# Genie benchmarks: a primer for the tix / fbl lakehouse

Written 2026-12-10. Learning only: nothing in the repo was changed and nothing was run in your workspace by me.

## How to read the tags

| Tag | Meaning |
|---|---|
| `[docs]` | I read the page this session (URL given). Short phrases only, the rest paraphrased |
| `[blog]` | A Databricks blog post: vendor material, useful but not independent |
| `[community]` | A forum answer, not official documentation |
| `[paper]` | A research paper I read in search results (excerpts only) |
| `[general]` | Industry knowledge from me. I did not verify it by search |
| `[repo]` | Read from `Databricks_18.zip` |
| `[workspace]` | You pasted the output. **So far this is empty** (see section 8) |
| `[reasoned]` | My inference. Treat as a hypothesis |

Pages read: `docs.databricks.com/aws/en/genie-agents/monitor` (the old `/genie/benchmarks` address redirects here), `docs.databricks.com/api/genie/v1/eval-run`, several versions of "Tune Genie Agent quality", and the Databricks blog "Genie One Accuracy: Why Curated Agents Need Governed Context" (Nov 19, 2026).

**Predict first.** Each section ends with a prediction box. Answer it in your head (or on paper) BEFORE you read section 10, where the answers are.

---

## 0. The one-paragraph answer

A benchmark is a saved list of questions, each optionally paired with SQL whose result is "the right answer". Databricks asks Genie each question as a brand-new conversation, runs both SQL statements, compares the **result sets**, and reports how many matched. It tests **Genie's interpretation** (did it pick the right measure, filter, grouping and table for a question in words). It does not test your data (your DQ rules do), and it does not test whether your metric formula is right (your semantic contracts do). A green benchmark means "Genie agreed with the gold SQL on these questions today", nothing more.

---

## 1. What a benchmark is

### Vocabulary

| Term | Meaning | Source |
|---|---|---|
| Benchmark question | A saved question on the **Benchmarks** tab of a Genie Agent. Up to 500 per agent | `[docs]` genie-agents/monitor |
| Ground truth / gold SQL | The optional **SQL Answer**. Its result set is the reference. Unity Catalog SQL functions are allowed | `[docs]` |
| Evaluation run | One execution of all questions, or a selected subset. Listed on the **Evaluations** tab with a timestamp | `[docs]` |
| Chat mode | Default. Genie's SQL result is compared with the SQL Answer's result | `[docs]` |
| Agent mode | Multi-step reasoning. An **LLM judge** grades the answer, guided by an optional **evaluation note**. You choose the mode per run, not per question | `[docs]` |
| Assessment | `GOOD`, `BAD`, or `NEEDS_REVIEW` (the UI says "Manual review needed") | `[docs]` API eval-run |
| Accuracy | Share of questions assessed Good. Appears only after manual-review questions have been judged by a person | `[docs]` |

### What exactly is compared?

- **Result sets, mainly.** The page's rating table lists an exact SQL-text match as Good, but every failure reason the API lists is about results or about an LLM's explanation. In practice, you should think "results". `[docs]` `[reasoned]`
- **Tolerances that are documented:** a different row order is still Good. Numbers that round to the same **4 significant digits** are Good. Only the first 5,000 rows of each result are compared. `[docs]`
- **Strictness that is documented:** an empty result or an error is Bad. **Extra columns are Bad.** A single-cell result that differs is Bad. `[docs]`
- **Who explains a Bad?** The API says LLM-judge reasons "explain the factors driving" a BAD result, and the release notes mention LLM explanations of what was wrong. My reading: the comparison decides Good or Bad, and an LLM explains why. The docs do not spell out that split. `[docs]` `[reasoned]`

### What happens to a question with no SQL?

It cannot be scored automatically. It is marked for manual review, and the run's accuracy number appears only after you have judged those questions. `[docs]` If you use the **Generate SQL** button, Genie writes the gold SQL itself: the docs say to review it, and I would go further (section 5).

### Two traps hidden in the tolerances (using our numbers)

1. **The 4-digit rule hides small errors.** Our seed-7 total earnings is 29,958.81 `[repo]` (tests/golden/golden.json). To four significant digits that is 29,960. An answer of 29,957 also rounds to 29,960, so it would be Good although it is wrong by about 2. Differences smaller than roughly one part in three thousand can pass. `[reasoned]` from the documented rule; the page does not say which rounding method is used.
2. **Extra columns turn a helpful answer into a Bad one.** "Total earnings by sale type" answered with `sale_type, fee_revenue, owned_inventory_profit, total_earnings` has extra columns compared with a gold SQL that returns two. Many users would call that a good answer. `[docs]` for the rule, `[reasoned]` for the example.

> **Predict:** P1, P2 in section 10.

---

## 2. What a benchmark is not

### The three things that can be wrong

```
  DATA            gold tables hold the right numbers
    |               checked by: DQ rules, quarantine, audits, WAP, golden.json
    v
  DEFINITION      the metric view computes the right thing
    |               checked by: semantic contracts (reconcile, expect, bounds,
    |               exprHash), lint, Page text reviewed by a person
    v
  INTERPRETATION  Genie maps the user's words to the right measure,
                  filter, grouping, table
                    checked by: ... nothing in our repo yet  <-- benchmarks live here
```

`[repo]` for the first two layers: `contracts/tix/semantic/tix_semantic_mv_sales.yaml` has `reconcile` tests (per sale type, per sport, total transfers) and a `bounds` test on `avg_fee_per_transfer` (0 to 1,000,000). Its header says the seed-7 golden numbers are checked by `verify --fixture seed7` and not inside the contract, because a contract test that only passes on fixture data would fail on live data.

### The chain of trust

```
 gold table  --reconcile (contract)-->  metric view  --benchmark-->  Genie answer
   (data)                              (definition)               (interpretation)
```

A benchmark compares Genie with your gold SQL. If the gold SQL is `MEASURE(total_earnings)` from the view, the benchmark never touches the gold table: a wrong formula in the view would pass, because Genie and the gold SQL agree with each other. The `reconcile` test is what stands between the view and the table. `[reasoned]`

**Consequence for your tiny hands-on in section 9:** write gold SQL against the **gold tables**, from the *Page definition in words*, not from the view. Keep one `MEASURE()` companion if you want to detect view drift.

### Our existing checks versus the gap

| Question | Covered by | Not covered |
|---|---|---|
| Are the numbers in gold right? | DQ rules, audits, `golden.json` | |
| Does `total_earnings` equal fee revenue plus owned-inventory profit? | `reconcile`, `exprHash` | |
| Does Genie use `total_earnings` when someone says "earnings"? | | **benchmark** |
| Does Genie refuse to invent "glorp rate"? | | **benchmark** (manual review or Agent mode) |
| Does Genie avoid averaging player averages when it bypasses the view? | | **benchmark** |

> **Predict:** P3.

---

## 3. Which Genie product has benchmarks

| Product | Benchmarks? | Evidence |
|---|---|---|
| **Genie Agent** (formerly "Genie Space") | Yes: Benchmarks tab, Chat and Agent mode, eval API (Beta) | `[docs]` The page says Genie Agents were formerly known as Genie Spaces |
| **Genie One** (the `/one` chat) | **I found no benchmark feature.** The API sidebar lists a "Genie One" group with a "response" resource that I did not open | `[docs]` absence of evidence; not proof |
| Genie Ontology | No. It is the context layer, not a test tool | `[docs]` ontology guide in the project |

So the ontology guide's "Agents are the successor to spaces" is a **rename** (same object), not a replacement of one feature by another. `[docs]`

### Where each input enters a Genie Agent

| Input | What it is | Interaction with benchmarks |
|---|---|---|
| Table and column descriptions, synonyms, join definitions (knowledge store, 200 snippets per agent) | Local context for this agent only. Does not change Unity Catalog | Used when a benchmark question runs |
| Example SQL queries (counts toward 100 instructions) | Genie can reuse or learn from them | Used when a benchmark runs. **If your example SQL equals your gold SQL, the benchmark is rigged** |
| Parameterized example queries and SQL functions | **Trusted assets**: when Genie uses one, the answer is marked as verified | A trusted-asset answer proves the agent can call that asset, not that Genie understands the question |
| Plain text instructions | Global rules | Used when a benchmark runs |
| Benchmarks | Evaluation only. Genie does **not** learn from benchmark questions or SQL | The docs say this explicitly |

`[docs]` tune-quality and genie-agents/monitor; `[docs]` for the "evaluation only" statement (research-agent glossary and the Microsoft mirror).

Each benchmark question runs as a **new conversation with no thread context** and uses the agent's instructions, example SQL and SQL functions. `[docs]`

### The big gap for us: our tests go through Genie One

- Genie One does not inherit the instructions inside each agent; those apply only when it routes the question to that agent. `[blog]`
- In Databricks' own insurance study, agents alone scored 83 percent overall, but when Genie One answered a definition question itself, only 34 percent were right in the agent-only setup. Adding the governed layer (certified metric views, domains, Pages) brought both paths to 100 percent on definitions. `[blog]` Vendor study, one fictional insurer, but the mechanism matters to us.
- So a benchmark run **inside an agent** tests the agent path. Whether an agent sees your Pages, domains and certification is **unverified**. It certainly sees what you attach to it. `[reasoned]`
- The same study tested Genie One **outside the benchmark feature**: 125 questions, each asked 3 times with a fresh service principal, answers logged to MLflow, two AI judges from different model families, bootstrap confidence intervals, expected answers computed independently in SQL, decoy tables and planted bad documents. `[blog]` That is the template for testing Genie One at scale (section 5).

> **Predict:** P4.

---

## 4. The failure taxonomy, applied to our data

The API lists these reasons for a Bad result. `[docs]` API eval-run. Examples are mine, on our real objects. "Prevented by the view?" is about `mv_sales`, `mv_fbl_batting` etc. as written in `sql/*/metric_views/` `[repo]`.

### Deterministic reasons (compared against the gold result)

| Reason | Realistic example on our data | Does the metric view prevent it? |
|---|---|---|
| `EMPTY_RESULT` | Genie filters `sale_type = 'resale'` but the stored value is spelled differently. The view's comment only says "for example primary or resale" | No. Value lists or sample values in column comments help |
| `RESULT_MISSING_ROWS` | A question "by sale type" answered with an inner join that drops sale types with no matching event | Partly: `rely: at_most_one_match` documents the join, but only for queries that use the view |
| `RESULT_EXTRA_ROWS` | Joining `tix_fact_ticket_transfer` to `tix_dim_event` by something other than `event_id`, fanning rows out | Partly, same reason |
| `RESULT_MISSING_COLUMNS` | "Fee revenue and profit by sale type" answered with only fee revenue | No |
| `RESULT_EXTRA_COLUMNS` | "Total earnings by sale type" answered with fee, profit and total | No. Also a false-negative risk |
| `SINGLE_CELL_DIFFERENCE` | "Total earnings" answered as `SUM(fee_total)`: leaves out owned-inventory profit | **Yes, if** Genie uses the `total_earnings` measure. No if it writes its own SQL |
| `EMPTY_GOOD_SQL` | Your gold SQL returns nothing, for example because a pipeline run is replacing gold while the benchmark runs (our runs are full reloads) | No: a harness problem, not Genie's |
| `COLUMN_TYPE_DIFFERENCE` | Same values, but Genie wraps the sum in `ROUND(..., 2)` and returns a double while the gold SQL returns `decimal(22,2)` | No. Your probe recorded `SUM(decimal(12,2))` returning `decimal(22,2)` `[repo]` test plan B2 |

### LLM-judge reasons (explanations)

| Reason | Realistic example | Prevented by the view? |
|---|---|---|
| `LLM_JUDGE_INCORRECT_METRIC_CALCULATION` | `AVG(batting_avg)` over player rows. The view says "never average player averages" and computes `SUM(h)/SUM(ab)` | **Yes, if used.** If Genie goes to `gold.fbl_fact_batting`, nothing stops it |
| `LLM_JUDGE_INSTRUCTION_COMPLIANCE_OR_MISSING_BUSINESS_LOGIC` | "Earnings" answered with primary ticket price included. The measure comment and Page say it is excluded | Same: only on the view path |
| `LLM_JUDGE_MISINTERPRETATION_OF_USER_REQUEST` | "Sales" answered as a dollar amount. In `mv_sales`, "sales" is a synonym of `transfers` (a count) | No. Your own synonyms can create the ambiguity |
| `LLM_JUDGE_INCORRECT_TABLE_OR_FIELD_USAGE` | Querying the older `mlb_dev` catalog, which Genie One really did link in your workspace (test plan finding 7) `[repo]`, or a silver table instead of gold | No. Drop the old catalog, limit the agent's sources |
| `LLM_JUDGE_MISSING_OR_INCORRECT_FILTER` | "Closed sales now" answered with `closed_ever` logic: `closed_ever` never un-closes, `closed_now` reflects refunds `[repo]` mv_installments | No |
| `LLM_JUDGE_MISSING_OR_INCORRECT_JOIN` | Joining players to teams by name | Partly |
| `LLM_JUDGE_MISSING_OR_INCORRECT_AGGREGATION` | Summing the non-additive `batters` (distinct count) across seasons | Partly: the comment warns "do not sum across groups" |
| `LLM_JUDGE_INCORRECT_FUNCTION_USAGE` | `DATE_TRUNC('MONTH', ...)` misused, or `MEASURE()` called on a measure that does not exist in that view | No |
| `LLM_JUDGE_INCOMPLETE_OR_PARTIAL_OUTPUT` | Top 3 returned when the gold returns all 8 teams | No |
| `LLM_JUDGE_FORMATTING_ERROR` | Different ORDER BY or presentation | No |
| `LLM_JUDGE_OTHER` | Anything else | |

**The lesson:** a metric view makes the correct path *available*; it does not *force* the path. Everything in the "No" and "Partly" cells is something a benchmark can see and your contracts cannot. `[reasoned]`

> **Predict:** P5.

---

## 5. How to design a good question set

### Rules

1. **Cover every measure and every key dimension once, with 2 to 4 phrasings.** Databricks recommends two to four phrasings of the same question, with the same gold SQL. `[docs]` For us that is roughly: `mv_sales` 5 measures, `mv_installments` about 5, `mv_engagement` about 6, `mv_fbl_batting` about 17, `mv_fbl_roster` a handful. Start with the measures people actually ask for.
2. **Test the words people use, including your own synonyms.** "earnings", "company earnings", "BA", "homers", "fees".
3. **Include questions that should NOT get a number.** "What is our glorp rate?" and "What will earnings be in 2028?" have no SQL answer. They need manual review or Agent mode with an evaluation note ("must say the term is not defined"). In Databricks' study, without that limit written on the metric view Genie forecast a 2027 ratio on every repeat. `[blog]`
4. **Include ambiguity on purpose.** "What is our revenue?" : the right behaviour is to explain that earnings exclude the primary ticket price, or to ask. Decide the expected behaviour in words first.
5. **Include edge cases:** a filter on a dimension (a sport with no sales), a period with no rows, ties in a "top team" question, a distinct count next to a sum.
6. **Keep gold SQL independent of the thing it tests.**
   - Write it **against gold tables**, from the Page text, not by copying the view's expression.
   - Do not use **Generate SQL** to create it: Genie would grade itself.
   - Do not use the same SQL as an **example SQL** in the agent: Genie can reuse examples directly, so the benchmark would measure memory, not understanding. `[docs]` for the reuse; `[reasoned]` for the consequence.
   - **Do not hard-code numbers.** Your `generate` task uses non-default settings, so the golden seed-7 numbers do not hold on live data (test plan A6 and Update 14 `[repo]`). Gold SQL runs live on each evaluation, so it follows the data. `[docs]` (the API result shows the gold SQL's own execution result)
   - Compare once against `golden.json` on the default fixture to prove the gold SQL itself is right.
7. **Separate the practice set from the exam set.** If you tune comments and instructions until the questions pass, the score measures the tuning. Hold back a share of questions you never look at while tuning. `[general]` (standard practice for any evaluation set; the Databricks study also froze agents tuned on separate practice questions `[blog]`)
8. **Make it ours:** include the real failures we have seen: earnings versus revenue, average of averages, the old `mlb_dev` catalog, `closed_ever` versus `closed_now`, a decoy table.

### How many questions are enough?

No documented number. Evidence of the problem: Databricks' 125-question result of 95 percent came with a 95 percent confidence interval of about 91 to 98, and a 12-question category moved about 15 points when two questions changed. `[blog]` With 20 questions, each question is 5 points. So treat a small set as a **tripwire** (anything below 100 percent on your certified core questions is worth a look), not as a measurement. `[reasoned]`

### Pitfalls of LLM judges

- They can be wrong or inconsistent. Databricks used two judges from different model families, which agreed on 95 to 99 percent of answers, and fixed rules made the final decision. `[blog]`
- Judging is only as good as your **evaluation note**. A vague note gives vague grading. `[reasoned]`
- A judge that shares a model family with the system under test may share its blind spots. `[general]`
- Spot-check by hand: read 10 percent of the "Good" ones, not only the "Bad" ones.

> **Predict:** P6.

---

## 6. Running and reading results

| Topic | What is known |
|---|---|
| Who can run | At least CAN EDIT on the agent. All eval API methods need CAN EDIT. `[docs]` |
| What a run costs | Each question makes Genie generate SQL and run it, and your gold SQL runs too. Genie products moved to pay-as-you-go with a free monthly allowance on July 8, 2026 `[docs]` (agent-mode page, GCP mirror). **How that applies to Free Edition is unknown** |
| Free Edition limits | A Databricks employee wrote that the free tier allows roughly 20 questions per minute in the UI and about 5 per minute through the API, and that agent features were temporarily restricted for abuse protection. `[community]` Not documentation |
| Run-to-run variation | Genie is non-deterministic: the same question can give different answers. `[docs]` So run important questions several times (Databricks used 3). `[blog]` |
| History | Details of each question's result are visible for **one week**. The generated SQL and the gold SQL stay. `[docs]` So log the accuracy of every run yourself if you want a trend. The API returns counts per run (`num_questions`, `num_correct`, `num_needs_review`), which a Job could write to a governance table. `[docs]` Beta |
| Cancelled or timed-out runs | Run status can be `DONE`, `EVALUATION_CANCELLED` or `EVALUATION_TIMEOUT`. Questions can individually be `EVALUATION_FAILED`. `[docs]` Do not read `num_correct / num_questions` without checking `num_done` |
| API scope | The `genie` scope. The public benchmark API currently evaluates **Chat mode only**. `[docs]` |

### When to run

After any change that could alter an answer: a metric view edit, a comment or synonym change, a Page edit, certification changing, a new table added to the agent. Also once after each pipeline change that reloads gold (but never **during** a pipeline run: your full reload can briefly change what the gold SQL sees). `[reasoned]`

### What is a sensible pass rate, and what to do on a drop?

There is no standard. My proposal `[reasoned]`:

1. Core set (about 15 to 25 questions on certified measures): expect all Good on 3 repeats. Any Bad is a defect to look at, not noise.
2. Wider set (phrasings, edge cases, ambiguity): track the trend, not a single number.
3. On a drop: (a) open the failing result and read the reason; (b) re-run only that question (the UI lets you re-run a subset); (c) classify: Genie error, gold SQL error, data changed, or ambiguous question; (d) fix the **cause** (a comment, a synonym, a Page, an instruction), never the gold SQL to match Genie; (e) re-run the whole set to see you broke nothing else.

---

## 7. The industry picture

| Fact | Tag |
|---|---|
| Text-to-SQL research evaluates by **execution accuracy**: run the generated SQL and the gold SQL, compare results. Same idea as Databricks Chat mode | `[general]` confirmed by the papers below |
| Spider 1.0 reached about 91 percent and BIRD about 73 percent for GPT-4-based methods, while Spider 2.0 (632 real enterprise workflows) saw about 21 percent for the best agent in the original paper | Paper (arXiv 2411.07763, Spider 2.0, ICLR 2025), not Databricks documentation. Numbers are from late 2024 and will be higher now. I did not re-check the current leaderboards |
| Benchmarks differ in strictness: BIRD requires an exact result match, Spider 2.0 allows extra columns | read in an arXiv paper (2511.21402). So scores across benchmarks are not comparable |
| Academic benchmarks are "idealized" compared with enterprise schemas, according to a 2026 EMNLP paper proposing enterprise versions with much larger schemas | arXiv/ACL 2026 findings paper |
| BIRD is described by Google as an industry standard for text-to-SQL | Google Cloud blog (vendor) |
| Databricks' 91 percent versus 58 percent: a vendor benchmark built with Turing on a fictional UK energy supplier. A third-party summary notes it does not disclose the task count, does not isolate the ontology's contribution, and has no independent replication | `[blog]` plus a secondary news summary (digg). Treat as marketing until you measure your own |
| Semantic-layer and BI vendors commonly offer some form of "golden question" or evaluation set | `[general]`. I did **not** verify specifics for any vendor |

### Is the benchmark idea a standard?

The idea (question plus gold SQL, compare execution results) is standard in research. The **Databricks feature** is vendor-specific, and its rules (4 significant digits, extra columns are Bad, one-week retention) are its own.

### What do such numbers not tell you?

- They do not tell you how users phrase things. Your phrasings do.
- They say nothing about questions you did not write.
- They are a snapshot of a non-deterministic system.
- A high score on questions written by the system's builders can be optimistic. `[general]`
- Execution accuracy cannot see **correct SQL answering the wrong question**: the loss-ratio example in the Databricks blog (two true answers to one question) is that problem. Your "earnings" versus "revenue" is the same. `[blog]`

---

## 8. Availability and access on Free Edition

### What I know

- You reported seeing **Genie Agents under Analytics** in your workspace. `[workspace]` reported by you, no output pasted.
- Nothing I read says Free Edition includes the Benchmarks tab or the evaluation API. A forum answer says agentic features on Free Edition had a temporary restriction and run on a more constrained pool. `[community]`
- Everything below is therefore **designed, not proven**.

### Checks to run, in this order (stop at the first fail and paste what you see)

| # | Do this | Pass looks like | Fail looks like | What to paste |
|---|---|---|---|---|
| C1 | Analytics, **Genie Agents**, **Create** (or **New**) | You can name an agent and pick data | A message that the feature is unavailable, or the button is missing | The message, word for word |
| C2 | Add only `pipeline_mlb_dev.semantic.mv_sales` as data. Do NOT add gold tables yet | The agent accepts a metric view as a source. **I have not verified that Genie Agents accept metric views** | An error naming the object type | The error |
| C3 | Ask the agent "What is total earnings?" in its chat | An answer with SQL. Click **Show code** | No answer, rate limit, or "no table found" | The SQL shown, and the number |
| C4 | Open the agent's **Configure** panel: note what you can add (text instructions, example SQL, SQL functions, knowledge store) | Panels exist | Missing panels | A list of what you see |
| C5 | Look for the **Benchmarks** tab near the top of the agent | Tab visible, with **Add benchmark** | Tab absent | A screenshot or the list of tabs |
| C6 | (Section 9 steps) Add 3 questions, click **Run benchmarks** | Evaluations tab shows a run with Accuracy | Run stays `RUNNING`, times out, or rate-limits | The run's status and counts |
| C7 | OPTIONAL, API: `GET $DATABRICKS_HOST/api/2.0/genie/spaces/<space_id>/eval-runs` with your token in the shell (never in Git). The space id is in the agent's URL | HTTP 200 and a JSON list (`eval_runs`), including the run from C6 | 401 token wrong, 403 permission or scope (needs `genie`), 404 the API is not available to you | Status code and body (remove tokens) |

If C1 or C5 fails, you can still learn sections 1 to 7 on paper, and run the by-hand method in Genie One: same questions, same gold SQL, you compare the numbers yourself, ask each 3 times in new chats. That is exactly what your H1 to H4 tests are, made systematic.

---

## 9. Small hands-on checks (designed, not proven)

Use catalog `pipeline_mlb_dev`. Both checks are read-only on your data.

### (a) Create the agent

C1 to C5 above. Add only `mv_sales` first. Fewer sources means fewer ways for Genie to pick the wrong table.

### (b) A first benchmark of 3 questions

Gold SQL is written against the **gold table** from the Page definition (fee revenue plus owned-inventory profit; "sales" meaning ownership transfers). The `MEASURE()` companion is only to detect view drift.

| # | Question | Gold SQL (independent) | Companion check | What it teaches |
|---|---|---|---|---|
| Q1 | What is total earnings? | `SELECT SUM(fee_total) + SUM(owned_inventory_profit) AS total_earnings FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer` | `SELECT MEASURE(total_earnings) FROM pipeline_mlb_dev.semantic.mv_sales` | The core "earnings excludes primary price" rule |
| Q2 | How much fee revenue came from each sale type? | `SELECT sale_type, SUM(fee_total) AS fee_revenue FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer GROUP BY sale_type` | `SELECT sale_type, MEASURE(fee_revenue) FROM pipeline_mlb_dev.semantic.mv_sales GROUP BY sale_type` | Grouping, plus the extra-columns trap if Genie adds more measures |
| Q3 | How many ticket sales are there? | `SELECT COUNT(*) AS transfers FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer` | `SELECT MEASURE(transfers) FROM pipeline_mlb_dev.semantic.mv_sales` | The synonym collision: "sales" is a synonym of `transfers` (a count) in our view, and people also say "sales" for dollars |

Notes:
- Q1's gold SQL sums the two columns separately on purpose. The view uses `SUM(fee_total + owned_inventory_profit)`. They agree only while neither column has NULLs: a NULL in one makes the combined form drop that row. Gold is designed NULL-free `[repo]` (project context), so a difference here would be a finding, not a bug in the benchmark.
- On the default seed-7 fixture the golden numbers are fee revenue 26,846.06, profit 3,112.75, total earnings 29,958.81, and 2,319 ledger rows. `[repo]` Your live Job's data is generated with other settings, so **expect different numbers**; compare the gold SQL and `MEASURE()` with each other, not with those figures.
- Add each question as a benchmark (**Benchmarks**, **Add benchmark**, paste the SQL into **SQL Answer**, click **Run** to see its result first). Then **Run benchmarks**, then open the evaluation and read, for each question, the model output next to the ground truth. `[docs]` Menu labels as documented; I have not seen your UI.
- Optional fourth question for later: "What is our glorp rate?" with no SQL. Expect Manual review needed, and judge it yourself.

> **Predict:** P7.

---

## 10. Prediction answers (read after predicting)

**P1.** (Also the question I asked in the chat.) Genie answers "total earnings" with `SUM(fee_total)`, which leaves out owned-inventory profit; gold SQL returns fee plus profit. On the seed-7 fixture that is 26,846.06 versus 29,958.81. They differ at the 4th significant digit (26,850 versus 29,960), so the rating is **Bad**, with the deterministic reason `SINGLE_CELL_DIFFERENCE`, plus likely an LLM explanation like `INCORRECT_METRIC_CALCULATION` or `MISSING_BUSINESS_LOGIC`. The comparison is about the **result sets**; the SQL text only matters if it matched exactly, and it would not here.

**P2.** Good, because 29,957 and 29,958.81 both round to 29,960 at 4 significant digits (assuming the usual rounding). That is the tolerance trap.

**P3.** Interpretation. The data and the definition are already covered by DQ rules, audits, `reconcile`, `expect`, `bounds` and golden numbers; none of those ask what Genie does with the words "earnings" or "glorp rate".

**P4.** Genie One has no benchmark feature that I could find, and an Agent benchmark tests the agent path, which may not use your Pages, domains and certification. So Genie One needs a by-hand or scripted harness like the one Databricks described. If you predicted "benchmarks cover Genie One", the docs I read do not support that.

**P5.** Mostly no. The view prevents wrong formula and wrong join only on the path where Genie uses it. Wrong table, wrong interpretation, wrong filter literal, extra columns and type differences all stay open.

**P6.** Gold SQL for "average fee per transfer", if copied from the view's expression, would pass even when the view's formula is wrong. A hard-coded seed-7 number would fail as soon as your Job reloads gold with its different generator settings. Both fail the independence rule.

**P7.** Q1 should be Good if Genie used `total_earnings` (or an equivalent sum of both columns), Q2 is where extra columns can make a correct answer Bad, and Q3 is the one most likely to expose a "sales" ambiguity. These are predictions about Genie's behaviour; I have no evidence yet.

---

## 11. Glossary

| Term | Meaning |
|---|---|
| Accuracy | Share of benchmark questions assessed Good in a run |
| Agent mode (benchmarks) | A run mode where an LLM judge grades multi-step answers against an evaluation note |
| Assessment | Good, Bad, or Needs review |
| Benchmark question | A saved test question in a Genie Agent |
| Chat mode | A run mode that compares result sets with the SQL Answer |
| Decoy table | A look-alike table that should not be used (used in Databricks' study) |
| Deterministic comparison | Comparing results by rules (rows, columns, cells), not by a model |
| Evaluation note | Text telling the LLM judge what a correct answer must contain |
| Evaluation run | One execution of a set of benchmark questions |
| Execution accuracy | Research term: share of generated SQL whose result equals the gold result |
| Genie Agent | The curated Genie object, formerly called a Genie Space |
| Genie One | The cross-workspace chat (`/one`) powered by the ontology |
| Gold (ground truth) SQL | The reference query whose result is the correct answer |
| Instructions | In an Agent: example SQL, SQL functions, text; limit 100 |
| Knowledge store | Agent-level descriptions, synonyms, joins and SQL expressions; limit 200 snippets |
| LLM judge | A model that explains or grades an answer |
| Manual review | A question that cannot be scored automatically |
| Modeled knowledge | Governed definitions you write: metric views, Pages, domains, certification |
| Non-determinism | The same question can give different answers on different runs |
| Practice set / exam set | Questions you tune against versus questions you hold back |
| Trusted asset | Parameterized example SQL or a SQL function that gives a verified answer |

## Sources

- https://docs.databricks.com/aws/en/genie-agents/monitor (benchmarks, modes, ratings, retention)
- https://docs.databricks.com/api/genie/v1/eval-run (evaluation API, Beta, failure reasons)
- https://docs.databricks.com/aws/en/genie-agents/tune-quality (instructions, trusted assets)
- https://www.databricks.com/blog/genie-one-accuracy-why-curated-agents-need-governed-context (vendor study)
- https://community.databricks.com/t5/generative-ai/are-there-limits-set-for-agent-mode-in-databricks-free-edition/m-p/155782 (Free Edition limits, community)
- https://arxiv.org/pdf/2411.07763 (Spider 2.0), https://arxiv.org/pdf/2511.21402 (BIRD versus Spider 2.0 strictness)
