"""GOLD: build and audit into a staging schema, then publish. (Write - Audit - Publish.)

Why not write straight into gold: if an assertion fails AFTER the table was overwritten, consumers can read bad data until
someone fixes it. Here every gold table is built in `gold_stage`, audited there, and only copied into `gold` by the separate
`gold-publish` step when every audit has passed. A failed audit leaves the published tables exactly as they were.
The transform for each table is a SQL file (default transforms/gold/<entity>.sql, or the contract's `transformSql`):
the contract points at the code, and the code never needs to know about the contract's rules.
"""
import argparse
import os
import sys
from datetime import datetime

from lakehouse.errors import StageFailure
from lakehouse.governance import append, stats_df
from lib.comments import contract_column_comments, describe, publish_with_comments
from lib.contract_checks import raise_if_broken, schema_conformance, write_results
from lib.contracts import cprops, main_object
from lib.dq_engine import RESULTS_DDL, apply_rules, load_rules, raise_if_failed
from lib import publish_guard as PG


def stage_table(physical: str) -> str:
    schema, rest = physical.split(".", 1)
    return f"{schema}_stage.{rest}"


def _transform_sql(ctx, gc):
    obj = main_object(gc)
    rel = cprops(gc).get("transformSql") or cprops(obj).get("transformSql") or f"gold/{cprops(obj)['entity']}.sql"
    path = os.path.join(ctx.transforms_dir, rel)
    if not os.path.exists(path):
        raise StageFailure(f"transform SQL not found: {path}. Gold contracts need a SQL file (default transforms/gold/<entity>.sql).")
    with open(path) as fh:
        return fh.read().strip().rstrip(";")


def build(ctx, entity):
    """Build one gold table into the staging schema and audit it. Does NOT touch the published table."""
    gc = ctx.contracts.entity("gold", entity, ctx.product)
    if gc is None:
        raise StageFailure(f"no gold contract for entity {entity!r}")
    spark = ctx.spark
    physical = main_object(gc)["physicalName"]
    stage = stage_table(physical)
    spark.sql(_transform_sql(ctx, gc)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(stage)
    built = spark.table(stage)

    rules = load_rules(spark, "gold", entity)
    pub_schema, stg_schema = physical.split(".")[0], stage.split(".")[0]
    for r in rules:   # the audit must look at the STAGED parents, not the published ones
        if r["rule_type"] == "referential":
            r["expression"] = r["expression"].replace(f"{pub_schema}.", f"{stg_schema}.", 1)
            parent = r["expression"].rsplit(".", 1)[0]
            if not spark.catalog.tableExists(parent):
                raise StageFailure(f"{r['rule_id']} needs {parent}: build that gold table first")
    _, _, res, _stats = apply_rules(spark, built, rules, ctx.run_id, "gold", entity, mode="assert")
    gold_n = built.count()
    extra = []

    props = cprops(main_object(gc))
    mode = props.get("reconcileMode") or ("rowcount" if props.get("reconcilesTo") else "none")
    if mode == "rowcount":                                   # the default: gold has as many rows as the silver table it came from
        silver_n = spark.table(props["reconcilesTo"]).count()
        extra.append((ctx.run_id, datetime.now(), "gold", entity, "GLD-RECON", "reconcile", "fail", abs(silver_n - gold_n),
                      gold_n, f"Row count gold = silver ({silver_n} vs {gold_n})"))
    elif mode == "sum":                                      # for tables that aggregate or fan out: a column total must still agree
        from pyspark.sql import functions as F
        s_tot = spark.table(props["reconcilesTo"]).agg(F.sum(props["reconcileSilverColumn"])).first()[0] or 0
        g_tot = built.agg(F.sum(props["reconcileColumn"])).first()[0] or 0
        extra.append((ctx.run_id, datetime.now(), "gold", entity, "GLD-RECON", "reconcile", "fail", 0 if s_tot == g_tot else 1,
                      gold_n, f"Sum of {props['reconcileColumn']}: gold {g_tot} vs silver {s_tot}"))
    for r in [x for x in load_rules(spark, "gold", entity) if x["rule_type"] == "sql_audit"]:     # whole-table checks written as SQL
        path = os.path.join(ctx.transforms_dir, "audits", r["expression"])
        if not os.path.exists(path):
            raise StageFailure(f"audit SQL not found: {path} (rule {r['rule_id']})")
        sql = open(path).read().strip().rstrip(";")
        extra.append((ctx.run_id, datetime.now(), "gold", entity, r["rule_id"], "sql_audit", "fail", spark.sql(sql).count(), gold_n, r["description"]))
    if extra:
        res = res.unionByName(spark.createDataFrame(extra, RESULTS_DDL))
    append(res, "governance.dq_rule_results")
    rows = schema_conformance(spark, ctx.run_id, gc, table=stage)
    write_results(spark, rows)
    PG.record_fingerprint(spark, ctx.run_id, stage)          # what publish() will insist is still true: this is the content that was audited
    ctx.log(f"  {stage}: {gold_n} rows audited  [contract {gc['id']} v{gc['version']}]")
    raise_if_failed(res)
    raise_if_broken(rows)


def publish(ctx):
    """Copy every audited staging table into gold. Reached only if all gold audits in this run passed."""
    spark = ctx.spark
    rr = spark.table("governance.dq_rule_results")
    audited = {r.table_name for r in rr.where((rr.run_id == ctx.run_id) & (rr.layer == "gold")).select("table_name").distinct().collect()}
    if not audited:
        raise StageFailure("nothing to publish: no gold audit was recorded for this run")
    # "An audit was recorded" is not "the audit passed": build() logs its results BEFORE it raises. So publish() must look at the
    # verdict itself, and look at ALL of this product's gold tables before copying ANY (all-or-nothing). Scoped to this product so a
    # failed audit in another product that shares the run cannot block this one.
    golds = ctx.contracts.layer("gold", ctx.product)
    entities = [cprops(main_object(gc))["entity"] for gc in golds]
    failed_rules = (rr.where((rr.run_id == ctx.run_id) & (rr.layer == "gold") & (rr.action == "fail") & (rr.violations > 0)
                             & rr.table_name.isin(entities)).select("table_name", "rule_id", "violations").collect())
    cr = spark.table("governance.contract_results")
    broken_contracts = (cr.where((cr.run_id == ctx.run_id) & cr.contract_id.isin([gc["id"] for gc in golds])
                                 & (cr.severity == "error") & (~cr.passed)).select("contract_id", "check_name").collect())
    if failed_rules or broken_contracts:
        why = [f"{r.table_name}:{r.rule_id} ({r.violations})" for r in failed_rules[:5]] + [f"{r.contract_id}:{r.check_name}" for r in broken_contracts[:5]]
        raise StageFailure("refusing to publish: this run's gold audit did not pass: " + "; ".join(why))
    todo = [gc for gc in golds if cprops(main_object(gc))["entity"] in audited]
    # Check every staged table against its audit-time fingerprint BEFORE copying any (all-or-nothing on this check): the audit vouched for that
    # content, so publish only what is still exactly it.
    changed = PG.changed_since_audit(spark, ctx.run_id, [stage_table(main_object(gc)["physicalName"]) for gc in todo])
    if changed:
        raise StageFailure("refusing to publish: a staged table is not what was audited: " + "; ".join(changed[:5]))
    for gc in todo:
        entity = cprops(main_object(gc))["entity"]
        physical = main_object(gc)["physicalName"]
        # Update 18: a replace takes its column comments from the incoming data and the staging tables have none, so every publish used to wipe them until the
        # `governance` task ran. The contract's comments are attached to the DataFrame being published (src/lib/comments.py), then read back and repaired if needed.
        columns, _ = contract_column_comments(main_object(gc))
        c = publish_with_comments(spark, stage_table(physical), physical, columns, log=ctx.log)
        n = spark.table(physical).count()
        PG.log_publish(spark, ctx.run_id, physical, n)           # one row per table: a crash part-way is then visible (tools/verify_run.py)
        append(stats_df(spark, dict(run_id=ctx.run_id, layer="gold", table_name=entity, rows_in=n, rows_deduped=0,
                                    rows_standardized=0, rows_warned=0, rows_rejected=0, rows_out=n)), "governance.dq_table_stats")
        ctx.log(f"  published {physical}: {n} rows; {describe(c)}")


def main(argv=None, spark=None):
    from lakehouse.cli import add_common_args
    from lakehouse.contract_store import load_contracts
    from lakehouse.context import make_context
    p = add_common_args(argparse.ArgumentParser(description=__doc__))
    p.add_argument("--entity", help="build and audit this gold entity (omit with --publish)")
    p.add_argument("--publish", action="store_true", help="publish the audited staging tables")
    args = p.parse_args(argv)
    from pyspark.sql import SparkSession
    ctx = make_context(args, spark or SparkSession.builder.getOrCreate())
    ctx.contracts = load_contracts(ctx.contracts_dir)
    ctx.use_catalog()
    publish(ctx) if args.publish else build(ctx, args.entity)


if __name__ == "__main__":
    sys.exit(main())
