-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J4. Schema drift: `fee_total` renamed `fees_total` in a scratch copy
-- MAGIC **Predict:** which of our checks notice (schema conformance in the pipeline, the contract lint, DQX `has_valid_schema`, the metric view)? Run `dqx/D7_catch_matrix_dqx.py` afterwards.

-- COMMAND ----------

CREATE OR REPLACE TABLE pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer_renamed AS
SELECT * EXCEPT (fee_total), fee_total AS fees_total FROM pipeline_mlb_dev.gold.tix_fact_ticket_transfer;

-- COMMAND ----------

-- A view over the renamed table: does it even compile?
CREATE OR REPLACE VIEW pipeline_mlb_dev.zz_lab.mv_sales_drift
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Scratch view for lab J4: still reads fee_total, which no longer exists."
source: pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer_renamed
measures:
  - name: fee_revenue
    expr: SUM(source.fee_total)
    display_name: "Fee revenue"
    comment: "Sum of fees."
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Record what happened at the CREATE VIEW (an error naming `fee_total`, or a view that fails only when queried). Sandbox simulation of the DQX side: `has_valid_schema` flags all 2,319 rows of a renamed table (it is a dataset-level check), and it does not raise.
