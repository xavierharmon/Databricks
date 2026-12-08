# Delta and lineage lab (Update 17)

**Status: written, NOT run.** Every "Result" cell below is empty on purpose. A line in "What it means" is a Databricks fact only after you paste the output that shows it.
Tags: `[sandbox]` proven here on Linux; `[docs]` stated in Databricks documentation (from memory of the docs, not re-read for this update: re-check before relying on a number);
`[hypothesis]` my reasoning, to be confirmed or killed by your output; `[workspace]` shown by output you pasted.

## Rules of the lab
- All writes go to the scratch schema `pipeline_mlb_dev.zz_lab`. Gold, silver and the metric views are only **read** (steps 1 and 9). Step 10 drops the schema.
- Run it in a notebook (Python cells; the SQL cells use `%sql` or `spark.sql`). No Job is needed. Paste the output of each numbered step back.
- Never `VACUUM ... RETAIN 0 HOURS`. Step 8 uses `DRY RUN` only.
- Run it when `tix-platform` is not running, so that history on the gold tables is quiet.

## Step 0. Scratch schema
```sql
CREATE SCHEMA IF NOT EXISTS pipeline_mlb_dev.zz_lab;
```

## Step 1. What does a real publish look like in the history? (read-only)
```sql
DESCRIBE HISTORY pipeline_mlb_dev.gold.tix_dim_event;
DESCRIBE DETAIL  pipeline_mlb_dev.gold.tix_dim_event;
SELECT run_id, table_name, published_at, rows_published
FROM pipeline_mlb_dev.governance.gold_publish_log
WHERE table_name = 'gold.tix_dim_event' OR table_name LIKE '%tix_dim_event'
ORDER BY published_at DESC LIMIT 10;
```
(If the last query fails on a column name, run `DESCRIBE TABLE pipeline_mlb_dev.governance.gold_publish_log` and use the real names.)

What to read: per version, `operation` and `operationParameters` (does it say overwrite? is `overwriteSchema` visible?), `operationMetrics` (`numOutputRows`, `numFiles`), `readVersion`.
How it relates to `gold_publish_log`: the log is **our** record (one row per table per run id, written after the write); `DESCRIBE HISTORY` is **Delta's** record (one row per commit, whoever wrote it).
One publish should be one commit; match the version timestamps to `published_at`. `[hypothesis]` A re-publish of identical data still creates a new version (Delta does not skip an identical overwrite): the history will tell.

Result: _(paste)_

## Step 2. The comment mystery: why did the probe lose a column comment and the real publish keep it?
Known `[workspace]`: probe line `comments_survive_a_publish_style_overwrite` said an overwrite + overwriteSchema save drops the column comment; after real publishes, 218 of 218 column comments survived.
Update 17 added the probe line `overwrite_publish_history_info`, which prints the operation of the probe's overwrite. Compare it with step 1.

Two hypotheses, both `[hypothesis]`, neither tested:
- **H1, same schema versus changed schema.** The probe overwrites with `SELECT 'a' AS k, 1 AS n`, whose columns are NOT NULL (literals), into a table whose columns are nullable. The real publish rewrites a table with the **same** schema it already has, run after run. Maybe Delta keeps column metadata when the new schema equals the old one and replaces it when it differs.
- **H2, different commit operation.** The two writes may be recorded as different operations (for example a plain write versus a table replace), and only one keeps column metadata.

The experiment separates them. Python cell:
```python
S = "pipeline_mlb_dev.zz_lab"
spark.sql(f"DROP TABLE IF EXISTS {S}.c1")
spark.sql(f"CREATE TABLE {S}.c1 (k STRING, n INT)")                      # nullable columns, like the real gold tables
spark.sql(f"INSERT INTO {S}.c1 VALUES ('a', 1)")
spark.sql(f"ALTER TABLE {S}.c1 ALTER COLUMN k COMMENT 'the key'")
def comments(t):
    return {r.col_name: (r.comment or "") for r in spark.sql(f"DESCRIBE TABLE {S}.{t}").collect() if r.col_name in ("k", "n")}
print("start             ", comments("c1"))

# A: overwrite with a DataFrame whose schema is IDENTICAL (same names, types, nullability): copy the table, read it back, overwrite
spark.sql(f"DROP TABLE IF EXISTS {S}.stage_same"); spark.sql(f"CREATE TABLE {S}.stage_same AS SELECT * FROM {S}.c1")
spark.table(f"{S}.stage_same").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.c1")
print("A same schema     ", comments("c1"))

# B: overwrite with a DataFrame whose columns are NOT NULL (what the probe did)
spark.sql(f"DROP TABLE IF EXISTS {S}.stage_diff"); spark.sql(f"CREATE TABLE {S}.stage_diff AS SELECT 'a' AS k, 1 AS n")
spark.table(f"{S}.stage_diff").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.c1")
print("B changed schema  ", comments("c1"))

# C: the same as A, WITHOUT overwriteSchema, from a table that has the NOT NULL schema now
spark.sql(f"ALTER TABLE {S}.c1 ALTER COLUMN k COMMENT 'the key again'")
spark.table(f"{S}.stage_same").write.mode("overwrite").saveAsTable(f"{S}.c1")
print("C no overwriteSchema", comments("c1"))
display(spark.sql(f"DESCRIBE HISTORY {S}.c1").select("version", "operation", "operationParameters"))
```
Reading it: if A keeps the comment and B drops it, H1 holds and the real publish is safe **only while the gold schema stays identical** (a contract change that alters a column's type or nullability would drop comments on the next publish, which is exactly why `governance` runs after every publish). If both lose it, H1 is dead and the real publish keeps comments for a reason we have not found: say so and leave the `governance` task in place. If the `operation` column differs between steps, H2 is alive. Do not accept either story without this output.

Result: _(paste the four print lines and the history table)_

## Step 3. Time travel, DEEP CLONE and RESTORE: is restore a cheap rollback for publish-after-audit?
```sql
CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.event_clone DEEP CLONE pipeline_mlb_dev.gold.tix_dim_event;
```
```python
t = "pipeline_mlb_dev.zz_lab.event_clone"
n0 = spark.table(t).count()
spark.table(t).limit(10).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t)      # "publish" #1: 10 rows
spark.table(t).limit(3).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t)       # "publish" #2: 3 rows
display(spark.sql(f"DESCRIBE HISTORY {t}").select("version", "timestamp", "operation", "operationMetrics"))
```
```sql
SELECT count(*) AS now_rows            FROM pipeline_mlb_dev.zz_lab.event_clone;
SELECT count(*) AS v_clone_rows        FROM pipeline_mlb_dev.zz_lab.event_clone VERSION AS OF 0;
SELECT count(*) AS v_after_publish_1   FROM pipeline_mlb_dev.zz_lab.event_clone VERSION AS OF 1;
-- TIMESTAMP AS OF: use a timestamp between two commits from the history above
-- SELECT count(*) FROM pipeline_mlb_dev.zz_lab.event_clone TIMESTAMP AS OF '<timestamp of version 1>';
RESTORE TABLE pipeline_mlb_dev.zz_lab.event_clone TO VERSION AS OF 0;
SELECT count(*) AS after_restore FROM pipeline_mlb_dev.zz_lab.event_clone;
DESCRIBE HISTORY pipeline_mlb_dev.zz_lab.event_clone;
```
Expected (design, not proven): `n0` rows at version 0, 10 at version 1, 3 now; after RESTORE the row count is `n0` again, and the history gains a `RESTORE` commit (restore does not erase history: it adds a version).
What it means for us:
- Restore is cheap `[docs]` because it re-points the table at old data files; it does not copy them. It works only while those files still exist: `VACUUM` deletes unreferenced files older than the retention period (default 7 days) and history is kept for 30 days by default `[docs, check]`.
- Restore is **per table**. Our publish writes 14 gold tables one after another and logs each; there is no multi-table transaction in Delta. So after a bad publish you would need to restore each affected table to the version before that run: `gold_publish_log` plus `DESCRIBE HISTORY` tell you which version, but the loop is yours to write. Publish-after-audit prevents the bad publish; restore is the second line, not a replacement. `[reasoned]`

Result: _(paste the counts and the history)_

## Step 4. Constraints versus our rule actions
```python
S = "pipeline_mlb_dev.zz_lab"
spark.sql(f"DROP TABLE IF EXISTS {S}.cons")
spark.sql(f"CREATE TABLE {S}.cons (id INT NOT NULL, price DECIMAL(12,2), name STRING)")
spark.sql(f"ALTER TABLE {S}.cons ADD CONSTRAINT price_positive CHECK (price > 0)")
for label, stmt in [("good row", f"INSERT INTO {S}.cons VALUES (1, 10.00, 'a')"),
                    ("NULL id", f"INSERT INTO {S}.cons VALUES (NULL, 5.00, 'b')"),
                    ("negative price", f"INSERT INTO {S}.cons VALUES (2, -1.00, 'c')"),
                    ("batch of 1 good + 1 bad", f"INSERT INTO {S}.cons VALUES (3, 7.00, 'd'), (4, -2.00, 'e')")]:
    try: spark.sql(stmt); print("accepted:", label)
    except Exception as e: print("REFUSED :", label, "->", " ".join(str(e).split())[:140])
print(spark.table(f"{S}.cons").orderBy("id").collect())
```
Expected (design): only the good row is stored; the mixed batch is refused as a whole. `[sandbox]` The same behaviour is what the probe line `delta_check_and_not_null_constraints` checks.

| Our rule action | Delta constraint equivalent | Difference that matters |
|---|---|---|
| `fail` | `NOT NULL`, `CHECK` | the nearest match: the write is refused, nothing is stored |
| `quarantine` | none | a constraint cannot keep the good rows and park the bad ones; our silver does exactly that and counts the rejects |
| `warn` | none | a constraint cannot allow-and-count |
| `standardize` / `fix` | none | a constraint cannot repair a value |
| `dedupe` | none | Unity Catalog `PRIMARY KEY` is informational (not enforced) `[docs]` |
Where constraints would help: as a last-line guard on gold (a `CHECK` that no published price is negative), because the write itself fails even if an audit had a gap. They would **not** replace the contract rules: they cannot count, repair or quarantine, and they say nothing to the report.

Result: _(paste)_

## Step 5. MERGE for an incremental upsert
```sql
CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.ledger DEEP CLONE pipeline_mlb_dev.gold.tix_fact_ticket_transfer;
CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.ledger_changes AS
  SELECT * FROM (SELECT * FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer ORDER BY transaction_id LIMIT 5);     -- 5 existing rows
UPDATE pipeline_mlb_dev.zz_lab.ledger_changes SET price = price + 1;                                               -- changed
INSERT INTO pipeline_mlb_dev.zz_lab.ledger_changes
  SELECT * REPLACE ('zz_new_1' AS transaction_id) FROM pipeline_mlb_dev.zz_lab.ledger_changes LIMIT 1;             -- 1 new key
MERGE INTO pipeline_mlb_dev.zz_lab.ledger AS t
USING pipeline_mlb_dev.zz_lab.ledger_changes AS s
ON t.transaction_id = s.transaction_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
SELECT operation, operationMetrics.numTargetRowsInserted AS ins, operationMetrics.numTargetRowsUpdated AS upd
FROM (DESCRIBE HISTORY pipeline_mlb_dev.zz_lab.ledger) WHERE operation = 'MERGE';
```
Expected (design): 5 updated, 1 inserted. Meaning for us: this is what an incremental silver or gold would do instead of rebuilding: touch only changed keys. It needs a **unique key** in the source batch (a duplicate source key makes the MERGE fail), which our `dedupe` and `unique` rules already provide in silver. It does not by itself handle deletes or late corrections (tix does not model them).

Result: _(paste)_

## Step 6. Change data feed
```sql
ALTER TABLE pipeline_mlb_dev.zz_lab.ledger SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
UPDATE pipeline_mlb_dev.zz_lab.ledger SET price = price + 1 WHERE transaction_id = 'zz_new_1';
SELECT transaction_id, price, _change_type, _commit_version FROM table_changes('pipeline_mlb_dev.zz_lab.ledger', 1) ORDER BY _commit_version, transaction_id;
```
Expected (design): `update_preimage` and `update_postimage` rows for `zz_new_1`, only for changes made **after** the feed was enabled (earlier versions return an error or nothing). Meaning for us: the feed is how a downstream table could process only what changed (incremental gold, or feeding a tag or audit), at the cost of extra storage.

Result: _(paste)_

## Step 7. mergeSchema versus overwriteSchema
```python
S = "pipeline_mlb_dev.zz_lab"
spark.sql(f"CREATE OR REPLACE TABLE {S}.evo AS SELECT 1 AS id, 'a' AS name")
new = spark.sql("SELECT 2 AS id, 'b' AS name, 'extra' AS added")
try: new.write.mode("append").saveAsTable(f"{S}.evo"); print("append with a new column: accepted")
except Exception as e: print("append with a new column: REFUSED ->", " ".join(str(e).split())[:140])
new.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{S}.evo")
print("after mergeSchema append:", spark.table(f"{S}.evo").columns, spark.table(f"{S}.evo").count(), "rows")
spark.sql("SELECT 3 AS id").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.evo")
print("after overwriteSchema   :", spark.table(f"{S}.evo").columns, spark.table(f"{S}.evo").count(), "rows")
```
Expected (design): the plain append is refused; `mergeSchema` adds the column (old rows get NULL) and keeps the rows; `overwriteSchema` replaces both schema and data. Meaning for us: gold today uses overwrite + overwriteSchema, so a contract change that adds a column simply works, at the price of replacing everything; an incremental load would use `mergeSchema` and must therefore treat "a new column appeared" as a contract-version event, not a silent one. Gold is NULL-free by contract, and a merged-in column is NULL for old rows: it would need a backfill.

Result: _(paste)_

## Step 8. OPTIMIZE and VACUUM (the effect is tiny at this size)
```sql
DESCRIBE DETAIL pipeline_mlb_dev.zz_lab.ledger;                 -- note numFiles, sizeInBytes
OPTIMIZE pipeline_mlb_dev.zz_lab.ledger;
DESCRIBE DETAIL pipeline_mlb_dev.zz_lab.ledger;                 -- numFiles may drop (small files compacted); on a table this small it may not change
VACUUM pipeline_mlb_dev.zz_lab.ledger DRY RUN;                  -- lists files it WOULD delete; with the default retention it will probably list nothing
```
Never run `VACUUM ... RETAIN 0 HOURS`: it deletes files that time travel and concurrent readers still need, and it ends step 3's rollback. Expected (design): little or no change. The lesson is the mechanism, not the number: many small files (one per micro-batch) are why OPTIMIZE exists once loads become incremental; a full overwrite each run writes few files and creates old versions that VACUUM removes later.

Result: _(paste)_

## Step 9. Lineage
Part A, in the UI (Catalog Explorer, Lineage tab), for: gold `tix_fact_ticket_transfer`, silver `tix_ticket_transaction`, and the metric view `semantic.mv_sales`. Note for each: is the tab there, is **column** lineage there, which upstream tables are listed.
Part B, system tables (the probe line `system_table[system.access.table_lineage]` and the new `system_table[system.access.column_lineage]` tell you whether they are readable; run it only if they are):
```sql
SELECT target_table_full_name, source_table_full_name, max(event_time) AS last_seen, count(*) AS events
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'pipeline_mlb_dev.gold.%' OR target_table_full_name LIKE 'pipeline_mlb_dev.semantic.%'
GROUP BY 1, 2 ORDER BY 1, 2;
```
Part C, what we **declare**: each contract lists upstream tables under `customProperties` > `dependsOn` (table-level only; there is no column-level lineage in our contracts) and foreign keys give a second kind of dependency.
```
python tools/contract_tool.py plan          # the dependency order the runner derives from those declarations
```
Compare: for each gold table, the set of observed upstream tables against the set of `dependsOn` entries (plus the staged copies the runner reads, which Databricks will show as `gold_stage` sources).
Expected differences `[hypothesis]`: Databricks lineage is recorded from what actually ran, so it will show `*_stage` tables, bronze tables behind silver, and metric-view sources; our contracts declare the logical parents only. A table in the observed set that the contract does not declare (or the reverse) is the finding.
**Proposal, not built:** a small `tools/lineage_diff.py` that reads `system.access.table_lineage` and the contracts' `dependsOn`, normalises `*_stage` and layer prefixes, and prints MISSING (observed but undeclared) and STALE (declared but never observed) per table. Build it only if Part B works in your workspace.

Result: _(paste what the tab showed and the query output)_

## Step 10. Clean up
```sql
DROP SCHEMA IF EXISTS pipeline_mlb_dev.zz_lab CASCADE;
```
Then confirm: `SHOW SCHEMAS IN pipeline_mlb_dev LIKE 'zz_*';` returns nothing (the probe schema `zz_probe` is dropped by the probe itself).

## What to bring back
The output of every step, the `overwrite_publish_history_info` line from a new probe run, and which of H1 and H2 survived. I will write the "what we saw, what it means for us" section from that and turn it into new probe lines only if the output shows a behaviour worth watching.
