-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J5. Does a description change reach the places that read it?
-- MAGIC **Predict:** after the comment change, which of these show the new text: `information_schema`, DQX's generated rules, a scratch Genie Agent over this table, Genie One?
-- MAGIC
-- MAGIC A scratch table with a column comment. Change the comment and watch where it shows. Then ask whether DQX's generated rules change (expected: no, descriptions generate no rules) and whether a scratch Genie Agent over this table shows the new text (it may keep its own agent-level description).

-- COMMAND ----------

CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.j5_demo (sale_id INT COMMENT 'old description', amount DECIMAL(10,2) COMMENT 'amount in dollars');

-- COMMAND ----------

SELECT column_name, comment FROM pipeline_mlb_dev.information_schema.columns WHERE table_schema = 'zz_lab' AND table_name = 'j5_demo';

-- COMMAND ----------

COMMENT ON COLUMN pipeline_mlb_dev.zz_lab.j5_demo.sale_id IS 'new description: one ownership transfer';

-- COMMAND ----------

SELECT column_name, comment FROM pipeline_mlb_dev.information_schema.columns WHERE table_schema = 'zz_lab' AND table_name = 'j5_demo';
