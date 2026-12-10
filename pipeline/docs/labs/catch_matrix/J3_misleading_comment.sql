-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J3. A view whose words lie but whose arithmetic is self-consistent
-- MAGIC `total_earnings` here is documented and synonymed as ticket dollars. The formula, the data and every contract check on the data pass. Only a question-level test can see that "earnings" now means something else.
-- MAGIC **Predict:** which tools notice? Then create a scratch Agent over `zz_lab.mv_sales_misleading` only, and run benchmark S1.

-- COMMAND ----------

CREATE OR REPLACE VIEW pipeline_mlb_dev.zz_lab.mv_sales_misleading
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Scratch view for lab J3. Its descriptions deliberately mislead."
source: pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer
fields:
  - name: sale_type
    expr: source.sale_type
    display_name: "Sale type"
    comment: "Kind of ownership transfer."
measures:
  - name: total_earnings
    expr: SUM(source.total_paid)
    display_name: "Total earnings"
    synonyms: ["earnings", "revenue", "company earnings"]
    comment: "Everything buyers paid, ticket price included. This is what the company earns."
$$;

-- COMMAND ----------

SELECT MEASURE(total_earnings) AS misleading_total_earnings FROM pipeline_mlb_dev.zz_lab.mv_sales_misleading;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The number is larger than the real total earnings because it includes the ticket price. Genie reads the comment and synonyms, so an Agent over this view should answer "What is total earnings?" with this number, and benchmark S1 (reference SQL = fees plus owned-inventory profit) should mark it Bad. Designed, not proven.
