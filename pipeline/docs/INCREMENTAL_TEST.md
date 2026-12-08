# Incremental load: the experiment and the analysis (Update 17)

**Status:** sections 1 and 2 are written from the code and from Databricks documentation I read on 2026-12-08. Section 3 ("What we measured") is EMPTY on purpose: it is filled only from output you paste after running Phase 9 of `docs/WORKSPACE_TEST_PLAN.md`. Nothing here is a measured fact about your workspace yet.
Tags: `[code]` read from this repo; `[docs]` stated in the Databricks page cited at the end; `[reasoned]` my inference; `[workspace]` shown by output you pasted (none yet).

## 1. What the experiment asks (and how the tools answer it)
| Question | How it is answered |
|---|---|
| What can trigger a run when files land? | Probes T1 to T4, then the two pipeline Jobs: a file arrival trigger on `landing/tix/_receipts/` (variant A) and a 3-minute schedule (variant B) |
| What does the CURRENT full-reload pipeline do under repeated deliveries? | `tools/drip_landing.py` delivers batches 1..N, one every X minutes, into the real landing folder; the lean pipeline Jobs run `pipeline` and `verify` on each trigger; report queries R1 to R5 |
| Is it idempotent and convergent? | After batch 6, the manual `verify --fixture seed7` compares the end state with `tests/golden/golden.json` (the numbers of a one-shot load of the same data) |
| What flickers during a run? | The full variant, run once, with a watcher on `information_schema.table_tags` and three Genie One questions |
| What would a real incremental design change? | Section 2 below, to be re-read against section 3 once you have numbers |

What the sandbox proved `[sandbox]`: a drip of batches 0..6 ends with exactly the files `stage --through 6` produces (compared byte for byte); every delivery appends one log row with the right batch, file count and bytes; a file is never visible under its final name while it is being written; the receipt appears after the data and outside every entity folder; a failed rename falls back to a direct copy and the log says `direct`; each Job file matches the live Job's `pipeline` and `verify` tasks, is created paused and queues overlaps. Each of those tests was broken on purpose and failed. It proved nothing about Databricks.

## 2. Analysis: full reload versus incremental, for this project

### 2.1 What the pipeline does today `[code]`
Bronze reads every file in each entity folder and overwrites the whole bronze table (`mode("overwrite")`, with `_metadata.file_path` as `_source_file`). Silver rebuilds from bronze. Gold is built in `gold_stage`, audited, then published table by table with overwrite + overwriteSchema and logged to `governance.gold_publish_log`. So the cost of a run grows with the **total** data ever delivered, not with what is new, and every trigger repeats all of it. The data here is small (the whole seed-7 set is 56 files, about 11 MB, 2,452 ledger rows after batch 6), so what a run costs today is mostly fixed overhead (starting compute, about 14 gold tables, each built, audited and published); that is a `[reasoned]` guess until section 3 has run times.

### 2.2 What a trigger can and cannot do (from the documentation) `[docs]`
- A file arrival trigger checks the watched location **recursively**, best effort about once a minute, and works on a Unity Catalog volume. Only **new** files trigger a run: overwriting a file of the same name does not. That is why the drip writes a new receipt file for every delivery: the snapshot files (`customer.csv`, `event.csv`) are replaced in place and would not fire on their own (probe T2 checks this on Free Edition).
- It has a cooldown ("minimum time between triggers", counted from when the previous run completes) and a debounce ("wait after last change"). Variant A sets 60 s and 30 s; these are my choices. Because the cooldown counts from run completion, an arrival trigger should rarely overlap runs; a schedule can.
- A watched location can hold at most 10,000 files and a workspace at most 50 jobs with such a trigger. The receipts folder stays tiny, which is the second reason to watch it and not `landing/tix` itself.

### 2.3 The options
| Option | What changes | Gains | Costs and risks for us |
|---|---|---|---|
| **A. Keep scheduled full reloads** | nothing; choose the interval | zero new code; contracts, audits, publish-after-audit and golden numbers stay exactly as proven; replaying a bad delivery is just re-running | cost per run grows with total data; freshness is bounded by run duration plus the interval; quota use is runs x duration |
| **B. Auto Loader into bronze** (`cloudFiles`, a checkpoint, `Trigger.AvailableNow` in a scheduled or file-triggered Job) | bronze becomes append-only; Databricks remembers which files it has read | only new files are read; the documentation recommends `AvailableNow` batch runs when low latency is not needed, and file events (or file notification) over directory listing as files accumulate; each file ingested exactly once | bronze is no longer "the whole input as of now": **snapshot entities** (`customer`, `event`, replaced in place) need an explicit rule such as "latest snapshot wins" in silver, and re-reading an overwritten file is an option to check in the documentation (I believe `cloudFiles.allowOverwrites` exists; not verified); our bronze contract checks (`BRZ-001/002`) and `schema_conformance` assume a whole table; Free Edition is said to allow one active pipeline per pipeline type, which matters only if this became a declarative pipeline |
| **C. Append or `MERGE` in silver** | silver upserts by primary key instead of rebuilding | rows that did not change are not touched; the lab's step 5 shows what a MERGE records | silver rules were written for a whole table: `unique` and exact-duplicate checks must now also look at what is already in silver, not just the new batch; a duplicate key inside one source batch makes MERGE fail, so in-batch dedupe has to come first; deletes and corrections are not modelled in tix at all |
| **D. Incremental gold** | publish only what changed | skips rebuilding 14 tables | the hard part: several gold tables are not additive (identity stitching, purchase journey, plan risk, propensity features depend on the whole history), so they would still be rebuilt; the audit `reconcile` to silver and the publish-after-audit gate (one all-or-nothing publish of 14 tables) would need redesign for partial publishes; change data feed (lab step 6) could carry "what changed" downstream `[reasoned]` |

### 2.4 How to decide, once section 3 has numbers (the rule, not the answer)
Let D be the measured duration of one full pipeline run and F the freshness you actually need.
- If D is a small fraction of F, and Free Edition lets the Job run that often, **A is enough** and every other option is cost with no benefit at this size.
- If D is not small against F (runs would overlap or queue), or runs are limited by quota, then the cost that matters is the **fixed** part of D versus the part that grows with data. Measure both: the drip adds batches 1..6 (about 20 percent more ledger rows over the history load), so run duration against batch number shows the growth rate directly (R2). If duration is flat while data grows, incremental logic would save almost nothing here, and the lesson for a larger system is about scale, not about this data.
- B is the first option to take at real scale (it removes the repeated whole-folder read at the source), then C for the tables where rebuild time grows, and D last, only for the tables that are truly additive.
Either way the `verify --fixture seed7` result after batch 6 is the convergence test: any incremental design must reproduce the golden numbers that the full reload reproduces.

### 2.5 What an incremental design would change in this repo `[reasoned]`
Contracts gain a watermark or batch column and a statement of whether a rule is scoped to the batch or to the table; `reconcile` and golden checks stay table-level; the runner's step kinds (`bronze`, `silver`, `gold`, `gold-publish`) stay, but `bronze` would read via a checkpoint and `silver` would MERGE; `stage --reset` goes away from the Job (landing is never wiped); the `deliver` task is replaced by whatever lands files. A migration like this is a MAJOR contract bump for anything whose semantics change.

## 3. What we measured
_(empty until you paste results. Fill: T1 to T5 outcomes; per variant the run list with start, duration and whether a run was queued; R1 to R5; the flicker counts; the three Genie answers; the golden check.)_

## Sources (read 2026-12-08)
- File arrival triggers: https://docs.databricks.com/aws/en/jobs/file-arrival-triggers (recursive check, only new files trigger, cooldown and debounce options, location limits)
- Auto Loader in production: https://docs.databricks.com/aws/en/ingestion/auto-loader/production (scheduled `Trigger.AvailableNow`, file events versus directory listing, `cleanSource`)
- Delta Lake time travel, constraints, change data feed, MERGE: Databricks documentation pages (not re-read for this update; the lab labels each claim)
- Free Edition limits (as you read them): 5 concurrent job tasks per account; one active pipeline per pipeline type
