-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J1. A metric view whose `total_earnings` forgets the owned-inventory profit
-- MAGIC **Predict:** who notices? (a) a reconcile-style check against the gold table, (b) our DQ rules, (c) DQX, (d) a Genie benchmark question "What is total earnings?" if the Agent uses this view.
-- MAGIC The scratch view reads only the scratch copy from J0.

-- COMMAND ----------

CREATE OR REPLACE VIEW pipeline_mlb_dev.zz_lab.mv_sales_broken
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Scratch copy of tix sales with a deliberately broken total_earnings (lab J1)."
source: pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer
fields:
  - name: sale_type
    expr: source.sale_type
    display_name: "Sale type"
    comment: "Kind of ownership transfer."
measures:
  - name: fee_revenue
    expr: SUM(source.fee_total)
    display_name: "Fee revenue"
    comment: "Sum of buyer and seller fees."
  - name: total_earnings
    expr: SUM(source.fee_total)
    display_name: "Total earnings"
    synonyms: ["earnings", "company earnings"]
    comment: "Fee revenue plus owned-inventory profit."
$$;

-- COMMAND ----------

-- The reconcile idea in one query: the view's number minus an independent number from the table. Zero means they agree.
SELECT
  (SELECT MEASURE(total_earnings) FROM pipeline_mlb_dev.zz_lab.mv_sales_broken)
  - (SELECT SUM(fee_total) + SUM(owned_inventory_profit) FROM pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer) AS reconcile_difference;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Expected from the definition (designed, not proven here):** the difference equals minus the owned-inventory profit (about -3,112.75 on seed-7 data). Our real semantic contract compares a view with the gold table this way (`reconcile`) and also fingerprints the formula (`exprHash`), so it would catch the same defect on the real view. DQX cannot: the data is fine. A Genie benchmark catches it only if Genie answers from this view.

-- COMMAND ----------

-- Optional: create a scratch Genie Agent whose ONLY source is zz_lab.mv_sales_broken, ask "What is total earnings?" and run benchmark S1 (reference SQL on the gold table).
SELECT 'see GENIE_AGENTS_LAB.md section 6 and CATCH_MATRIX_LAB.md J1' AS next_step;
