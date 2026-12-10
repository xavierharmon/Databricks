-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J2. Bad rows in the scratch copy: a negative fee and a duplicated transaction
-- MAGIC **Predict:** DQX rules generated from the gold contract (only not-null and schema checks in the sandbox) versus the same rules plus two hand-written ones. Run `dqx/D7_catch_matrix_dqx.py` after this.
-- MAGIC Writes only to `zz_lab`.

-- COMMAND ----------

UPDATE pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer
SET fee_total = -5.00
WHERE transaction_id = (SELECT MIN(transaction_id) FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer);

-- COMMAND ----------

INSERT INTO pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer
SELECT * FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer WHERE transaction_id = (SELECT MIN(transaction_id) FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer);

-- COMMAND ----------

SELECT COUNT(*) AS rows_now, COUNT(DISTINCT transaction_id) AS distinct_ids, SUM(CASE WHEN fee_total < 0 THEN 1 ELSE 0 END) AS negative_fees
FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Expected (sandbox simulation):** 2,320 rows, 2,319 distinct ids, 1 negative fee on seed-7 data. DQX with only the generated rules flags 0 rows; with `is_not_less_than(fee_total, 0)` and `is_unique(transaction_id)` it flags 2 rows. Our own gold audits would catch the duplicate and the negative fee in a real run (they run on the staged table inside the pipeline), but they do not look at this copy.
