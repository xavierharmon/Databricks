-- Databricks notebook source
-- MAGIC %md
-- MAGIC # J9. Clean up the scratch schema
-- MAGIC Drops `pipeline_mlb_dev.zz_lab` and everything in it (copies, scratch views, the J5 demo). Nothing outside `zz_lab` is touched. Before you run it, copy anything you want to keep (the benchmark log CSV is in the lab Volume folder, not here).
-- MAGIC Delete any scratch Genie Agents by hand in the UI.

-- COMMAND ----------

DROP SCHEMA IF EXISTS pipeline_mlb_dev.zz_lab CASCADE;
