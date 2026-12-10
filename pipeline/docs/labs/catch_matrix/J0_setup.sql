-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J0. Scratch schema and copies for the catch matrix
-- MAGIC Creates `pipeline_mlb_dev.zz_lab` and COPIES of two gold tables. Nothing else is touched. Every later J notebook writes only inside `zz_lab`. Clean up with `J9_cleanup.sql`.
-- MAGIC Do not run while the `tix-platform` Job is running (it replaces the gold tables this copies).

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS pipeline_mlb_dev.zz_lab;

-- COMMAND ----------

CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer AS SELECT * FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer;

-- COMMAND ----------

CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.tix_dim_event AS SELECT * FROM pipeline_mlb_dev.gold.tix_dim_event;

-- COMMAND ----------

-- Baseline numbers the later steps are compared with (write them down).
SELECT COUNT(*) AS rows_copied, SUM(fee_total) AS fee_revenue, SUM(fee_total) + SUM(owned_inventory_profit) AS total_earnings
FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer;
