"""DQX shadow check: run DQX beside our engine on the same rows and report where they agree. REPORT ONLY.

    run_tool.py --code-dir <.../code> dqx --catalog pipeline_mlb_dev --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline \\
                --product fbl,tix --run-id {{job.run_id}}
    options: --entities team,player   --strict (exit 1 if any translated rule differs)   --require-dqx (exit 1 if DQX is not installed)
             --no-write (print only)   --local-mode (tests on open-source Spark: no USE CATALOG)

What it does, per silver entity: builds the typed rows exactly as the silver stage does (the SELECT generated from the contracts), reads the
compiled rules from governance.dq_rules, translates what it can into DQX checks, runs both engines on the rows after our dedupe step, and writes
one line per rule to governance.dqx_comparison (agree | differ | not_translated, with row counts). Nothing the pipeline builds is touched.

Exit code: always 0, except --strict with a difference, or --require-dqx without DQX. If DQX cannot be imported it says so and exits 0: a missing
optional library must not turn a data run red. (If the Job ENVIRONMENT fails to install DQX, the task fails before this code runs: see docs/DQX_INTEGRATION.md.)
"""
import argparse
import os
import sys
from datetime import datetime

from lakehouse.contract_store import load_contracts
from lib.contracts import compile_all_rules, cprops, main_object, typed_select
from lib.dq_engine import load_rules
from lib.dqx_adapter import DQX_VERSION, coverage
from lib.dqx_shadow import COMPARISON_DDL, dqx_status, run_entity, to_frame


def entities_for(cs, products, wanted=None):
    """[(product, entity, silver contract, source contract)] for every silver entity that also has a source contract."""
    out = []
    for product in products:
        for sv in cs.layer("silver", product):
            ent = cprops(main_object(sv)).get("entity")
            src = cs.entity("source", ent, product)
            if ent and src is not None and (not wanted or ent in wanted):
                out.append((product, ent, sv, src))
    return out


def main(argv=None, engine=None):
    """`engine` is for tests only (a DQEngine built without workspace credentials); a Job never passes it."""
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="")
    p.add_argument("--pipeline-root", required=True)
    p.add_argument("--product", default="fbl,tix")
    p.add_argument("--entities", default="")
    p.add_argument("--run-id", default="")
    p.add_argument("--strict", action="store_true")
    p.add_argument("--require-dqx", action="store_true")
    p.add_argument("--no-write", action="store_true")
    p.add_argument("--local-mode", action="store_true")
    a = p.parse_args(argv)

    ok, info = dqx_status()
    if not ok:
        print(f"DQX NOT AVAILABLE: {info}\n  nothing was compared. Install it with: pip install {'databricks-labs-dqx==' + DQX_VERSION}")
        return 1 if a.require_dqx else 0
    if info != DQX_VERSION:
        print(f"NOTE: DQX {info} is installed; this code was tested with {DQX_VERSION}. A difference below may be a version difference.")

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    if not a.local_mode:
        if not a.catalog:
            p.error("--catalog is required (or --local-mode)")
        spark.sql(f"USE CATALOG {a.catalog}")
    run_id = a.run_id or datetime.now().strftime("dqx-%Y%m%d-%H%M%S")
    cs = load_contracts(a.pipeline_root.rstrip("/") + "/contracts")
    products = [x.strip() for x in a.product.split(",") if x.strip()]
    wanted = {x.strip() for x in a.entities.split(",") if x.strip()}

    cov = coverage([r for r in compile_all_rules(cs) if r["layer"] == "silver"])
    print(f"DQX shadow check, run {run_id}, DQX {info}")
    print(f"rule coverage (all silver rules in the contracts): {cov['translated']} of {cov['total']} can be translated, {cov['unsupported']} cannot")
    for t, why in sorted(cov["reasons"].items()):
        print(f"   not translated: {t}: {why}")

    all_rows, summaries = [], []
    for product, ent, sv, src in entities_for(cs, products, wanted):
        bronze = main_object(src)["physicalName"]
        if not spark.catalog.tableExists(bronze):
            print(f"  {ent}: {bronze} does not exist (run the pipeline first): skipped")
            continue
        typed = spark.sql(typed_select(sv, src))
        rules = load_rules(spark, "silver", ent)
        if not rules:
            print(f"  {ent}: no active rules in governance.dq_rules: skipped")
            continue
        rows, summ = run_entity(spark, run_id, "silver", ent, typed, rules, engine=engine)
        all_rows += rows
        summaries.append(summ)

    print(f"\n{'entity':24s}{'rows':>8s}{'rules':>7s}{'agree':>7s}{'differ':>8s}{'not translated':>16s}")
    for s in summaries:
        print(f"{s['entity']:24s}{s['rows_checked']:8d}{s['rules']:7d}{s['agree']:7d}{s['differ']:8d}{s['not_translated']:16d}")
    differ = [r for r in all_rows if r[7] == "differ"]
    for r in differ:
        print(f"  DIFFERS  {r[3]}.{r[4]} ({r[5]}, {r[6]}): ours={r[8]} dqx={r[9]} both={r[10]} ours_only={r[11]} dqx_only={r[12]}  {r[15]}")
    if all_rows and not a.no_write:
        spark.sql(f"CREATE TABLE IF NOT EXISTS governance.dqx_comparison ({COMPARISON_DDL})")
        to_frame(spark, all_rows).write.mode("append").saveAsTable("governance.dqx_comparison")
        print(f"wrote {len(all_rows)} rows to governance.dqx_comparison")
    print(f"result: {sum(s['agree'] for s in summaries)} rules agree, {len(differ)} differ, {sum(s['not_translated'] for s in summaries)} not translated")
    return 1 if (a.strict and differ) else 0


if __name__ == "__main__":
    sys.exit(main())
