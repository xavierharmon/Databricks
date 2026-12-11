"""Run DQX beside our engine on the SAME rows and compare, rule by rule. Report-only: it changes no table the pipeline builds.

What it answers: "for the rules we can translate, does DQX flag exactly the rows our engine flags?"  Per rule it reports
  both       rows flagged by both engines
  ours_only  flagged by our engine but not by DQX     (DQX would let these through)
  dqx_only   flagged by DQX but not by our engine     (DQX is stricter, or the translation differs)
and, for a rule that cannot be translated, why not. A rule is only called `agree` when ours_only and dqx_only are both zero.

Fairness: both engines see the frame AFTER our dedupe step (exact duplicates removed), because our engine judges key uniqueness after
dedupe and DQX does not dedupe at all. Our side reuses the engine's own predicates (dq_engine._add_flag), so "ours" is exactly what the
pipeline decides, not a re-implementation. DQX is imported lazily: without it installed, dqx_status() says so and nothing else is touched.
"""
from datetime import datetime
from functools import reduce

from pyspark.sql import DataFrame, Window, functions as F

from lib import dq_engine as E
from lib.dqx_adapter import DQX_VERSION, translate_rule, translate_rules

COMPARISON_DDL = ("run_id STRING, checked_at TIMESTAMP, layer STRING, table_name STRING, rule_id STRING, rule_type STRING, action STRING, "
                  "status STRING, ours_rows BIGINT, dqx_rows BIGINT, both_rows BIGINT, ours_only BIGINT, dqx_only BIGINT, "
                  "rows_checked BIGINT, dqx_version STRING, note STRING")


def dqx_status():
    """-> (True, installed version) or (False, why not). Never raises."""
    try:
        from importlib.metadata import version
        from databricks.labs.dqx.engine import DQEngine      # noqa: F401
        return True, version("databricks-labs-dqx")
    except Exception as e:                                    # noqa: BLE001  (ImportError, a broken install, a version clash)
        return False, f"{type(e).__name__}: {str(e)[:200]}"


def make_engine():
    from databricks.sdk import WorkspaceClient
    from databricks.labs.dqx.engine import DQEngine
    return DQEngine(WorkspaceClient())


def dedupe_frame(df: DataFrame, rules: list) -> DataFrame:
    """The same first pass as dq_engine.apply_rules: later exact copies are removed for rules with action dedupe."""
    if "_row_id" not in df.columns:
        df = df.withColumn("_row_id", F.monotonically_increasing_id())
    for r in [x for x in rules if x["action"] == "dedupe"]:
        w = Window.partitionBy(*[F.col(E._q(c)) for c in E.data_columns(df)]).orderBy("_row_id")
        df = df.withColumn("_dup", F.row_number().over(w) > 1).where(~F.col("_dup")).drop("_dup")
    return df


def _translatable(rules):
    return [r for r in rules if translate_rule(r, df_columns=["x"])["status"] == "translated"]


def _empty_flags(spark):
    return spark.createDataFrame([], "row_id BIGINT, rule_id STRING")


def ours_flags(spark, df: DataFrame, rules: list) -> DataFrame:
    """(row_id, rule_id) for every row our engine's predicate flags, for the translatable rules only."""
    use = _translatable(rules)
    if not use:
        return _empty_flags(spark)
    flagged, flags = df, []
    for i, r in enumerate(use):
        flagged = E._add_flag(spark, flagged, r, f"_o{i}")
        flags.append((r, f"_o{i}"))
    parts = [flagged.where(F.col(f)).select(F.col("_row_id").alias("row_id"), F.lit(r["rule_id"]).alias("rule_id")) for r, f in flags]
    return reduce(DataFrame.unionByName, parts)


def dqx_flags(spark, df: DataFrame, rules: list, engine=None):
    """-> ((row_id, rule_id) frame, translation report). A row counts once per rule, whatever the criticality."""
    checks, report = translate_rules(rules, [c for c in df.columns if not c.startswith("_")])
    if not checks:
        return _empty_flags(spark), report
    out = (engine or make_engine()).apply_checks_by_metadata(df, checks)
    errs = out.select("_row_id", F.explode_outer("_errors").alias("x"))
    warns = out.select("_row_id", F.explode_outer("_warnings").alias("x"))
    flags = (errs.unionByName(warns).where(F.col("x").isNotNull())
             .select(F.col("_row_id").alias("row_id"), F.col("x.user_metadata")["rule_id"].alias("rule_id")).distinct())
    return flags, report


def compare(spark, ours: DataFrame, dqx: DataFrame, report: list, rows_checked: int, layer: str, table: str, run_id: str,
            version: str = DQX_VERSION, rules_by_id: dict = None):
    """-> list of tuples shaped like COMPARISON_DDL, one per rule (translated or not)."""
    o, d = ours.withColumn("_o", F.lit(1)), dqx.withColumn("_d", F.lit(1))
    j = o.join(d, ["row_id", "rule_id"], "full_outer")
    agg = (j.groupBy("rule_id").agg(F.sum(F.coalesce("_o", F.lit(0))).alias("o"), F.sum(F.coalesce("_d", F.lit(0))).alias("d"),
                                    F.sum(F.when(F.col("_o").isNotNull() & F.col("_d").isNotNull(), 1).otherwise(0)).alias("b")).collect())
    counts = {r["rule_id"]: (int(r["o"] or 0), int(r["d"] or 0), int(r["b"] or 0)) for r in agg}
    now, out = datetime.now(), []
    for rep in report:
        rid = rep["rule_id"]
        if rep["status"] != "translated":
            out.append((run_id, now, layer, table, rid, rep["rule_type"], rep["action"], "not_translated", None, None, None, None, None,
                        int(rows_checked), version, rep["reason"][:400]))
            continue
        o_n, d_n, b = counts.get(rid, (0, 0, 0))
        status = "agree" if (o_n == b and d_n == b) else "differ"
        note = "" if status == "agree" else ("DQX is stricter on these rows" if d_n > b and o_n == b else
                                              "DQX lets some of our flagged rows through" if o_n > b and d_n == b else "both differ")
        out.append((run_id, now, layer, table, rid, rep["rule_type"], rep["action"], status, o_n, d_n, b, o_n - b, d_n - b,
                    int(rows_checked), version, note))
    return out


def run_entity(spark, run_id: str, layer: str, entity: str, typed: DataFrame, rules: list, engine=None, version: str = DQX_VERSION):
    """Compare both engines on one entity. -> (rows for governance.dqx_comparison, summary dict)."""
    df = dedupe_frame(typed, rules)
    n = df.count()
    ours = ours_flags(spark, df, rules)
    dqx, report = dqx_flags(spark, df, rules, engine)
    rows = compare(spark, ours, dqx, report, n, layer, entity, run_id, version)
    st = [r[7] for r in rows]
    return rows, {"entity": entity, "rows_checked": n, "rules": len(rows), "agree": st.count("agree"), "differ": st.count("differ"),
                  "not_translated": st.count("not_translated")}


def to_frame(spark, rows: list) -> DataFrame:
    return spark.createDataFrame(rows, COMPARISON_DDL)
