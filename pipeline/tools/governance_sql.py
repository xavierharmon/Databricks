"""Governance for the tables the RUNNER builds (fbl and tix): table and column comments from the contracts, and certification behind a gate.

    run_tool.py --code-dir <.../code> governance --catalog pipeline_mlb_dev --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline \\
        --product fbl,tix [--apply] [--certify --run-id {{job.run_id}}]

Why this exists: sql/governance/*.sql comments, tags, grants and certifies the OLD Lahman tables (gold.dim_player, gold.fact_batting_season ...) and runs only in the
notebook-era Job. Nothing touched gold.fbl_* or gold.tix_*. Genie and the catalog read comments and certification, so those tables were invisible to them.

What it does, and why this way:
  * Comments come FROM THE CONTRACTS (the single source of truth): the table comment is the contract's purpose; a column comment is the column's description.
    Descriptions that merely repeat the column name ("customer id" for customer_id) say nothing, so they are SKIPPED and counted, not written.
    Fill them in the contracts and the next run writes them. Metric views carry their own comments inside their YAML, so only their certification is handled here.
  * Default is a DRY RUN that prints the SQL. --apply runs it. One failing statement is reported and skipped; it never stops the rest or fails the Job.
  * Run it AFTER every gold publish, not once: gold-publish rewrites each table with overwrite + overwriteSchema, and whether Delta keeps comments through that
    is not verified (the `probe` tool has a line for it). Re-applying is idempotent.
  * --certify is GATED: it refuses unless the given --run-id has verification rows (governance.run_verification) and every one of them passed. A certified tag
    is a statement that "this came from a run that passed its checks"; without the gate it would only be a label.
  * Needs ASSIGN on the governed tag system.certification_status for --certify. The tag syntax follows the Databricks docs and has not been run in this workspace.
"""
import os
import sys

from lib.contracts import cprops, main_object

PRODUCTS = ("fbl", "tix")
TAG = "`system.certification_status` = `certified`"


def sql_str(text: str) -> str:
    """A Spark SQL string literal. Backslash escapes, NOT a doubled quote: in Spark SQL 'It''s' is two adjacent literals and silently becomes 'Its'."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'").replace("\r", " ").replace("\n", " ") + "'"


def is_placeholder(column: str, description: str) -> bool:
    """True when a description just restates the column name, so writing it as a comment would add nothing."""
    d = " ".join(str(description or "").lower().replace("_", " ").replace(".", " ").split())
    return d == "" or d == " ".join(column.lower().replace("_", " ").split())


def build_statements(contracts, catalog, products=PRODUCTS, certify=False):
    """[(kind, sql)] for every gold table and semantic view of the given products. Pure: it touches nothing."""
    out, skipped = [], 0
    for product in products:
        for c in contracts.layer("gold", product):
            obj = main_object(c)
            fq = f"{catalog}.{obj['physicalName']}"
            purpose = (c.get("description") or {}).get("purpose") or obj.get("description")
            if purpose:
                out.append(("table_comment", f"COMMENT ON TABLE {fq} IS {sql_str(purpose)}"))
            for p in obj.get("properties", []):
                if is_placeholder(p["name"], p.get("description")):
                    skipped += 1
                else:
                    out.append(("column_comment", f"COMMENT ON COLUMN {fq}.{p['name']} IS {sql_str(p['description'])}"))
            if certify:
                out.append(("certify", f"SET TAG ON TABLE {fq} {TAG}"))
        if certify:
            for c in contracts.layer("semantic", product):
                out.append(("certify", f"SET TAG ON VIEW {catalog}.{main_object(c)['physicalName']} {TAG}"))
    return out, skipped


def certification_gate(spark, catalog, run_id, gold_tables=None):
    """(ok, why). Certify only a run whose verification ran and fully passed, and (Update 16) that is still the LATEST publisher of every gold table.

    Why the second rule: verification vouches for the gold tables as that run left them. If another run (a test Job, a manual re-run) re-published
    gold afterwards, the tables are no longer what the verification saw, and certifying with the old run id would vouch for something unchecked.
    `gold_tables` = physical names as logged in governance.gold_publish_log (for example "gold.tix_dim_event"). None skips the publisher check
    (kept so older callers still work); main() always passes the list.
    """
    if not run_id:
        return False, "--certify needs --run-id: the run whose verification vouches for these tables"
    try:
        rows = spark.table(f"{catalog}.governance.run_verification").where(f"run_id = '{run_id}'").collect()
    except Exception as e:  # noqa: BLE001
        return False, f"cannot read governance.run_verification: {str(e)[:120]}"
    if not rows:
        return False, f"no verification rows for run {run_id}: run the verify task first (it must also pass)"
    failed = [r.check_id for r in rows if not r.passed]
    if failed:
        return False, f"verification for run {run_id} has failing checks: {failed[:5]}"
    note = ""
    if gold_tables:
        try:
            log_rows = spark.table(f"{catalog}.governance.gold_publish_log").collect()
        except Exception as e:  # noqa: BLE001
            return False, f"cannot read governance.gold_publish_log: {str(e)[:120]}"
        wanted, last = set(gold_tables), {}
        for r in log_rows:
            if r.table_name in wanted and (r.table_name not in last or r.published_at >= last[r.table_name][1]):
                last[r.table_name] = (str(r.run_id), r.published_at)
        never = sorted(t for t in wanted if t not in last)
        other = sorted(f"{t} (last published by run {v[0]})" for t, v in last.items() if v[0] != str(run_id))
        if never or other:
            bits = ([f"never logged: {never[:5]}"] if never else []) + ([f"re-published by another run: {other[:3]}"] if other else [])
            return False, (f"run {run_id} is not the latest publisher of every gold table ({'; '.join(bits)}): its verification no longer describes what is in gold. "
                           f"Run the whole Job again, or certify the run that published last")
        note = f"; run {run_id} is the latest publisher of all {len(wanted)} gold tables"
    return True, f"{len(rows)} verification checks passed for run {run_id}{note}"


def apply(spark, statements, log=print):
    ok, failed = 0, []
    for kind, sql in statements:
        try:
            spark.sql(sql)
            ok += 1
        except Exception as e:  # noqa: BLE001: report and carry on; one missing table must not stop the rest
            failed.append((kind, sql[:110], " ".join(str(e).split())[:140]))
    for kind, sql, why in failed[:15]:
        log(f"  skipped [{kind}] {sql} -> {why}")
    if len(failed) > 15:
        log(f"  ... and {len(failed) - 15} more skipped")
    return ok, failed


def _take(argv, name, default=None, flag=False):
    for i, a in enumerate(argv):
        if a == name:
            if flag:
                del argv[i]
                return True
            if i + 1 < len(argv):
                v = argv[i + 1]
                del argv[i:i + 2]
                return v
        if not flag and a.startswith(name + "="):
            del argv[i]
            return a.split("=", 1)[1]
    return False if flag else default


def main(argv, log=print, spark=None):
    """Exit code: 0 normally; 1 when --certify --apply was asked for and the gate is CLOSED, so a certify task that certified nothing is RED, not green.
    (Update 14: it used to exit 0, so a closed gate looked like a success in the Job.) Comments are still applied, because they do not depend on the gate.
    `spark` is injectable so a test can run this without Databricks."""
    argv = list(argv)
    catalog, root, run_id = _take(argv, "--catalog"), _take(argv, "--pipeline-root"), _take(argv, "--run-id")
    products = tuple(p for p in (_take(argv, "--product", "fbl,tix") or "").split(",") if p)
    do_apply, certify = _take(argv, "--apply", flag=True), _take(argv, "--certify", flag=True)
    if not (catalog and root):
        raise SystemExit("usage: run_tool.py governance --catalog C --pipeline-root R [--product fbl,tix] [--apply] [--certify --run-id ID]")
    from lakehouse.contract_store import load_contracts
    contracts = load_contracts(os.path.join(root, "contracts"))
    gate_closed = False
    if spark is None and (do_apply or certify):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
        if catalog != "spark_catalog":
            spark.sql(f"USE CATALOG {catalog}")
    if certify:
        gold_tables = [main_object(c)["physicalName"] for p in products for c in contracts.layer("gold", p)]
        ok, why = certification_gate(spark, catalog, run_id, gold_tables)
        log(f"certification gate: {'open' if ok else 'CLOSED'}: {why}")
        if not ok:
            gate_closed = True
            log("*** CERTIFICATION NOT APPLIED: the gate is CLOSED (reason above). No table or view was certified. Comments are still handled below. ***")
            certify = False
    statements, skipped = build_statements(contracts, catalog, products, certify)
    counts = {}
    for kind, _ in statements:
        counts[kind] = counts.get(kind, 0) + 1
    log(f"governance for {','.join(products)} in {catalog}: " + ", ".join(f"{n} {k}" for k, n in sorted(counts.items()))
        + f"; {skipped} column descriptions skipped because they only repeat the column name (write real ones in the contracts)")
    if not do_apply:
        log("DRY RUN (add --apply to run it). The SQL:")
        for _, sql in statements:
            log(sql + ";")
        if gate_closed:
            log("DRY RUN with a CLOSED gate: with --apply this run would certify nothing and FAIL (exit 1).")
        return 0
    ok, failed = apply(spark, statements, log)
    log(f"applied {ok} statements, {len(failed)} skipped")
    if gate_closed:
        log("*** FAILING ON PURPOSE: certification was requested with --apply but the gate is closed, so nothing was certified. ***")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
