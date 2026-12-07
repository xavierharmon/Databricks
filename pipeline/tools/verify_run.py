"""Post-run verification: READ-ONLY assertions on what a pipeline run actually produced. Run it as a Job task AFTER the pipeline.

    run_tool.py --code-dir <.../code> verify --catalog pipeline_mlb_dev --pipeline-root /Volumes/<cat>/governance/pipeline \
        --run-id {{job.run_id}} --product fbl,tix [--fixture seed7]

Two kinds of check, and the difference matters:
  GENERIC (always run, any data): they test the pipeline's own bookkeeping, so they stay true on live data.
    - the run left a step log;  every published gold table is non-empty;
    - no gold table was published by a run whose gold audit failed (catches a bypassed publish guard);
    - every gold table of a product was last published by the same run (a crash part-way through publish leaves a mix);
    - the code that ran has a passing test run on record (the gate really ran, on THIS code version).
  FIXTURE (only with --fixture seed7): compare the run with tests/golden/golden.json. These are only true when the input is the fixed
    fixture (the shipped FBL files and the seed-7 tix generator). Never pass --fixture for live data: it would fail for good reasons.

Every result is printed and written to governance.run_verification (visible in governance.v_check_results as family
post_run_verification). The exit code is 1 if anything failed. Give this task `Run if: All done` so it also audits a failed run.
"""
import json
import os
import sys
from datetime import datetime


def _take(argv, name, default=None):
    for i, a in enumerate(argv):
        if a == name and i + 1 < len(argv):
            v = argv[i + 1]
            del argv[i:i + 2]
            return v
        if a.startswith(name + "="):
            del argv[i]
            return a.split("=", 1)[1]
    return default


def generic_checks(spark, run_id, products, root, contracts):
    from lib import publish_guard as PG, test_log
    from lib.contracts import cprops, main_object
    out = []
    steps = {r.step: r.status for r in spark.table("governance.pipeline_step_log").where(f"run_id = '{run_id}'").collect()}
    out.append(("run_recorded", bool(steps), ">0 step log rows", f"{len(steps)} rows", f"run {run_id}"))
    rr, cr = spark.table("governance.dq_rule_results"), spark.table("governance.contract_results")
    gold_tables = {r.tableName for r in spark.sql("SHOW TABLES IN gold").collect()}
    for p in products:
        entities = [cprops(main_object(c))["entity"] for c in contracts.layer("gold", p)]
        tables = [f"{p}_{e}" for e in entities]
        empty = [t for t in tables if t in gold_tables and spark.table(f"gold.{t}").count() == 0]
        missing = [t for t in tables if t not in gold_tables]
        out.append((f"gold_not_empty[{p}]", not empty and not missing, "every gold table has rows",
                    f"empty: {empty or 'none'}; missing: {missing or 'none'}", ""))
        published = any(s.endswith("gold-publish") and st == "ok" and (s.startswith(f"{p}:") or ":" not in s) for s, st in steps.items())
        bad_rules = rr.where((rr.run_id == run_id) & (rr.layer == "gold") & (rr.violations > 0) & rr.table_name.isin(entities)).count()
        bad_contracts = cr.where((cr.run_id == run_id) & cr.contract_id.isin([c["id"] for c in contracts.layer("gold", p)])
                                 & (cr.severity == "error") & (~cr.passed)).count()
        out.append((f"no_publish_after_failed_audit[{p}]", not (published and (bad_rules or bad_contracts)),
                    "published only when every gold audit passed", f"published={published}, failing rules={bad_rules}, broken contracts={bad_contracts}", ""))
        ids, unlogged, mixed = PG.mixed_runs(spark, [main_object(c)["physicalName"] for c in contracts.layer("gold", p)])
        out.append((f"gold_from_one_run[{p}]", not mixed, "every gold table was last published by the same run",
                    f"last published by {sorted(set(ids.values())) or 'no log yet'}; never logged: {unlogged or 'none'}",
                    "a crash part-way through gold-publish leaves gold from two runs: run the Job again, it rebuilds and republishes every table"))
    version = test_log.code_version(root)
    tested = 0
    if version:
        t = spark.table("governance.test_runs")
        tested = t.where((t.code_version == version) & (t.outcome == "passed")).count()
    out.append(("code_was_tested", bool(version) and tested > 0, "a passing test run for this code version",
                f"version {version or '(none: no VERSION.json)'}; passing test runs {tested}", "run the tests task with --catalog before the pipeline"))
    return out


def fixture_checks(spark, run_id, products, golden_path):
    from lib import golden
    with open(golden_path) as fh:
        g = json.load(fh)
    out = []
    for p in products:
        exp = g.get(p)
        if not exp:
            out.append((f"fixture[{p}]", False, "a golden section", "none in golden.json", ""))
            continue
        silver = golden.silver_snapshot(spark, run_id)
        tables = list(exp["gold_rows"])
        actual = {**{k: {t: v for t, v in silver[k].items() if t in exp[k]} for k in ("silver_rejected", "silver_rows_out")},
                  **golden.gold_snapshot(spark, tables)}
        if "kpis" in exp:
            r = spark.table("gold.tix_fact_ticket_transfer").selectExpr(
                "CAST(sum(fee_total) AS STRING) f", "CAST(sum(owned_inventory_profit) AS STRING) p",
                "CAST(sum(fee_total) + sum(owned_inventory_profit) AS STRING) e").first()
            actual["kpis"] = {"fee_revenue": r.f, "owned_inventory_profit": r.p, "total_earnings": r.e}
        for key in ("silver_rejected", "silver_rows_out", "gold_rows", "gold_sums", "kpis"):
            if key in exp:
                d = golden.diff(exp[key], actual.get(key, {}))
                out.append((f"fixture_{key}[{p}]", not d, "equals golden.json", "; ".join(d[:4]) or "equal", ""))
    return out


def main(argv):
    argv = list(argv)
    catalog, root, run_id = _take(argv, "--catalog"), _take(argv, "--pipeline-root"), _take(argv, "--run-id")
    products = [p for p in (_take(argv, "--product", "fbl,tix") or "").split(",") if p]
    fixture = _take(argv, "--fixture")
    if not (catalog and root and run_id):
        raise SystemExit("usage: run_tool.py verify --catalog C --pipeline-root R --run-id ID [--product fbl,tix] [--fixture seed7]")
    from pyspark.sql import SparkSession
    from lakehouse.contract_store import load_contracts
    from lib import test_log
    spark = SparkSession.builder.getOrCreate()
    if catalog != "spark_catalog":                  # open-source Spark (local tests) has no USE CATALOG; Unity Catalog does
        spark.sql(f"USE CATALOG {catalog}")
    contracts = load_contracts(os.path.join(root, "contracts"))
    results = generic_checks(spark, run_id, products, root, contracts)
    if fixture:
        results += fixture_checks(spark, run_id, products, os.path.join(root, "tests", "golden", "golden.json"))
    now = datetime.now()
    for cid, ok, exp, act, detail in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {cid}: expected {exp}; actual {act}" + (f" ({detail})" if detail and not ok else ""))
    test_log.record_verification(spark, catalog, [(run_id, now, cid, bool(ok), str(exp), str(act), str(detail)) for cid, ok, exp, act, detail in results])
    failed = [r[0] for r in results if not r[1]]
    print(f"verification of run {run_id}: {len(results) - len(failed)} passed, {len(failed)} failed" + (f": {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
