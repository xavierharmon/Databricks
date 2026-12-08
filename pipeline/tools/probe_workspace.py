"""Probe what THIS workspace can actually do, before we design anything that depends on it. Informational: it never fails the Job.

    run_tool.py --code-dir <.../code> probe --catalog pipeline_mlb_dev [--keep]

Why: several planned pieces rest on Databricks features that this project has never run on Free Edition (metric views and MEASURE() types, row
filters and column masks, time travel and RESTORE, system tables, outbound network for alerts). Finding out AFTER building on them is the expensive way.
Each probe prints one line:  PASS (it worked) | FAIL (it ran and was refused: the message says why) | INFO (a fact to read) | MANUAL (cannot be probed from code).
It creates objects only in the schema <catalog>.zz_probe and drops it at the end (--keep leaves it for inspection). Nothing else is touched.
Send the printed output back: it decides the design of the semantic layer, the security work, alerting and the catalog publish.
"""
import os
import sys

SCHEMA = "zz_probe"


def _msg(e, n=170):
    return " ".join(str(e).split())[:n]


def _first(spark, sql):
    return spark.sql(sql).collect()


def run_probes(spark, catalog, emit):
    q = f"{catalog}.{SCHEMA}" if catalog != "spark_catalog" else SCHEMA

    def probe(name):
        def deco(fn):
            try:
                ok, detail = fn()
                emit("PASS" if ok else "FAIL", name, detail)
            except Exception as e:  # noqa: BLE001: a probe's whole job is to report what was refused
                emit("FAIL", name, _msg(e))
            return fn
        return deco

    emit("INFO", "environment", f"python {sys.version.split()[0]}")
    for mod in ("yaml", "pytest"):
        try:
            __import__(mod)
            emit("PASS", f"python_module[{mod}]", "importable")
        except ImportError:
            emit("FAIL", f"python_module[{mod}]", "not installed: add it under the task's Environment and libraries")

    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {q}")
        spark.sql(f"DROP TABLE IF EXISTS {q}.t")
        spark.sql(f"CREATE TABLE {q}.t (k STRING, v DECIMAL(12,2), s STRING)")
        spark.sql(f"INSERT INTO {q}.t VALUES ('a', 10.50, 'alice@example.com'), ('a', 4.25, 'bob@example.com'), ('b', 7.00, 'carol@example.com')")
    except Exception as e:  # noqa: BLE001
        emit("FAIL", "scratch_setup", f"could not create the probe schema/table, so nothing else can be probed: {_msg(e)}")
        return

    @probe("delta_time_travel_and_restore")
    def _():
        hist = _first(spark, f"DESCRIBE HISTORY {q}.t")
        spark.sql(f"INSERT INTO {q}.t VALUES ('c', 1.00, 'dan@example.com')")
        now_n = spark.table(f"{q}.t").count()
        v_before = len(hist) - 1
        old_n = spark.sql(f"SELECT * FROM {q}.t VERSION AS OF {v_before}").count()
        spark.sql(f"RESTORE TABLE {q}.t TO VERSION AS OF {v_before}")
        back_n = spark.table(f"{q}.t").count()
        return (now_n == 4 and old_n == 3 and back_n == 3), f"history rows {len(hist)}; before {old_n}, after insert {now_n}, after RESTORE {back_n} (expected 3, 4, 3)"

    @probe("delta_describe_history_and_detail")
    def _():
        h = _first(spark, f"DESCRIBE HISTORY {q}.t")
        d = _first(spark, f"DESCRIBE DETAIL {q}.t")[0]
        ops = [r["operation"] for r in h]
        return bool(h and d), f"history operations (newest first) {ops}; DESCRIBE DETAIL has {len(d)} fields incl. numFiles={d['numFiles']}, sizeInBytes={d['sizeInBytes']}"

    @probe("delta_timestamp_as_of_and_deep_clone")
    def _():
        spark.sql(f"DROP TABLE IF EXISTS {q}.t_clone")
        ts = _first(spark, f"DESCRIBE HISTORY {q}.t")[0]["timestamp"]
        n_ts = spark.sql(f"SELECT * FROM {q}.t TIMESTAMP AS OF '{ts}'").count()
        spark.sql(f"CREATE TABLE {q}.t_clone DEEP CLONE {q}.t")
        n_clone = spark.table(f"{q}.t_clone").count()
        return (n_ts >= 0 and n_clone == spark.table(f"{q}.t").count()), f"TIMESTAMP AS OF the latest commit returned {n_ts} rows; DEEP CLONE copied {n_clone} rows"

    @probe("delta_change_data_feed")
    def _():
        spark.sql(f"DROP TABLE IF EXISTS {q}.cdf")
        spark.sql(f"CREATE TABLE {q}.cdf (k STRING, v INT) TBLPROPERTIES (delta.enableChangeDataFeed = true)")
        spark.sql(f"INSERT INTO {q}.cdf VALUES ('a', 1), ('b', 2)")
        spark.sql(f"UPDATE {q}.cdf SET v = 20 WHERE k = 'b'")
        kinds = sorted({r["_change_type"] for r in _first(spark, f"SELECT * FROM table_changes('{q}.cdf', 0)")})
        return kinds == ["insert", "update_postimage", "update_preimage"], f"change types seen {kinds} (expected insert, update_postimage, update_preimage)"

    @probe("delta_check_and_not_null_constraints")
    def _():
        spark.sql(f"DROP TABLE IF EXISTS {q}.cons")
        spark.sql(f"CREATE TABLE {q}.cons (k STRING NOT NULL, v INT)")
        spark.sql(f"ALTER TABLE {q}.cons ADD CONSTRAINT v_positive CHECK (v > 0)")
        refused = []
        for label, stmt in (("NULL into NOT NULL", f"INSERT INTO {q}.cons VALUES (NULL, 1)"), ("CHECK violated", f"INSERT INTO {q}.cons VALUES ('a', -1)")):
            try:
                spark.sql(stmt)
            except Exception:  # noqa: BLE001: the refusal IS the result
                refused.append(label)
        return len(refused) == 2, f"refused: {refused} (a constraint fails the whole write, unlike our quarantine action, which keeps the good rows)"

    @probe("volume_file_rename_and_hidden_names")
    def _():
        import shutil
        base = f"/Volumes/{catalog}/bronze/landing"
        if not os.path.isdir(base):
            return True, f"INFO: {base} is not visible from here (laptop?), so the Volume rename could not be probed"
        d = f"{base}/zz_probe_rename"
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        try:
            with open(f"{d}/.part.csv.tmp", "w") as f:
                f.write("k,v\nhidden,1\n")
            with open(f"{d}/_receipt.csv", "w") as f:
                f.write("k,v\nreceipt,1\n")
            with open(f"{d}/.final.csv.tmp", "w") as f:
                f.write("k,v\nx,1\n")
            os.replace(f"{d}/.final.csv.tmp", f"{d}/final.csv")
            seen = spark.read.option("header", "true").csv(d + "/").count()
            return (os.path.exists(f"{d}/final.csv") and seen == 1), f"rename into place worked; Spark read {seen} row(s) from a folder holding one visible file, one '.'-prefixed temp file and one '_'-prefixed file (expected 1: both hidden names ignored)"
        finally:
            shutil.rmtree(d, ignore_errors=True)

    @probe("content_fingerprint_on_this_engine")
    def _():
        from lib import publish_guard as PG
        a = PG.fingerprint(spark, f"{q}.t")
        spark.sql(f"INSERT INTO {q}.t VALUES ('z', 9.99, 'eve@example.com')")
        b = PG.fingerprint(spark, f"{q}.t")
        spark.sql(f"DELETE FROM {q}.t WHERE k = 'z'")
        c = PG.fingerprint(spark, f"{q}.t")
        return (a != b and a == c), f"unchanged table stable: {a == c}; an inserted row changes it: {a != b} (publish_guard.fingerprint)"

    @probe("metric_view_with_measure")
    def _():
        spark.sql(f"""CREATE OR REPLACE VIEW {q}.mv WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: {q}.t
fields:
  - name: key
    expr: k
measures:
  - name: total
    expr: SUM(v)
  - name: n
    expr: COUNT(1)
$$""")
        rows = _first(spark, f"SELECT key, MEASURE(total) AS total, MEASURE(n) AS n FROM {q}.mv GROUP BY key ORDER BY key")
        sch = {f.name: f.dataType.simpleString() for f in spark.sql(f"SELECT MEASURE(total) AS total, MEASURE(n) AS n FROM {q}.mv").schema.fields}
        emit("INFO", "measure_return_types", f"SUM(decimal(12,2)) -> {sch['total']}; COUNT(1) -> {sch['n']}  (decides whether strictTypes can be turned on)")
        ok = [(r.key, float(r.total), r.n) for r in rows] == [("a", 14.75, 2), ("b", 7.0, 1)]
        return ok, f"MEASURE() results {[tuple(map(str, r)) for r in rows]}"

    @probe("row_filter_on_a_table")
    def _():
        spark.sql(f"CREATE OR REPLACE FUNCTION {q}.only_a(k STRING) RETURN k = 'a'")
        spark.sql(f"ALTER TABLE {q}.t SET ROW FILTER {q}.only_a ON (k)")
        n = spark.table(f"{q}.t").count()
        return n == 2, f"rows visible through the filter: {n} (expected 2 of 3)"

    @probe("metric_view_honours_the_row_filter")
    def _():
        got = {r.key: r.n for r in _first(spark, f"SELECT key, MEASURE(n) AS n FROM {q}.mv GROUP BY key")}
        return got == {"a": 2}, f"metric view over the filtered table returned {got} (expected only key 'a' if filters carry through)"

    @probe("column_mask")
    def _():
        spark.sql(f"ALTER TABLE {q}.t DROP ROW FILTER")
        spark.sql(f"CREATE OR REPLACE FUNCTION {q}.mask_s(s STRING) RETURN '***'")
        spark.sql(f"ALTER TABLE {q}.t ALTER COLUMN s SET MASK {q}.mask_s")
        vals = {r.s for r in _first(spark, f"SELECT s FROM {q}.t")}
        return vals == {"***"}, f"values seen through the mask: {sorted(vals)}"

    @probe("comments_survive_a_publish_style_overwrite")
    def _():
        # gold.publish() writes with mode overwrite + overwriteSchema. If Delta drops comments there, the governance task must re-apply them after EVERY publish.
        spark.sql(f"DROP TABLE IF EXISTS {q}.cm")
        spark.sql(f"DROP TABLE IF EXISTS {q}.cm_stage")
        spark.sql(f"CREATE TABLE {q}.cm (k STRING COMMENT 'the key column', n INT)")
        spark.sql(f"COMMENT ON TABLE {q}.cm IS 'the table comment'")
        spark.sql(f"CREATE TABLE {q}.cm_stage AS SELECT 'a' AS k, 1 AS n")
        spark.table(f"{q}.cm_stage").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{q}.cm")
        rows = _first(spark, f"DESCRIBE TABLE EXTENDED {q}.cm")
        col_kept = any(r.col_name == "k" and (r.comment or "") == "the key column" for r in rows)
        tbl_kept = any(r.col_name == "Comment" and (r.data_type or "") == "the table comment" for r in rows)
        return (col_kept and tbl_kept), (f"column comment kept: {col_kept}; table comment kept: {tbl_kept}"
                                          + ("" if (col_kept and tbl_kept) else "  -> comments are LOST by publish: run the governance task after every publish (it is idempotent)"))

    @probe("overwrite_publish_history_info")
    def _():
        # Update 17: the history of the overwrite the comments probe just did. Compare with DESCRIBE HISTORY of a real gold table (docs/DELTA_AND_LINEAGE_LAB.md, step 1)
        # to see whether the two writes differ in operation or in operationParameters, which would explain why the probe loses column comments and the real publish does not.
        h = _first(spark, f"DESCRIBE HISTORY {q}.cm")[0]
        return True, f"INFO: latest commit on the overwritten table: operation={h['operation']}; operationParameters={dict(h['operationParameters'])}"

    @probe("alter_set_tags_key_value")
    def _():
        spark.sql(f"ALTER TABLE {q}.t SET TAGS ('data_product' = 'probe', 'product_artifact' = 'probe')")
        return True, "ALTER TABLE ... SET TAGS with key = value pairs was accepted (this is how the tag task writes data_product and product_artifact)"

    @probe("set_tag_key_only")
    def _():
        spark.sql(f"SET TAG ON TABLE {q}.t `probe_domain`")
        return True, "SET TAG ON TABLE with a key and no value was accepted (this is how the tag task writes the domain tag)"

    @probe("tag_mixed_key_only_form_info")
    def _():
        # The form the tag task used before Update 11: a key-only entry mixed into SET TAGS. It failed with PARSE_SYNTAX_ERROR in the first Job run.
        try:
            spark.sql(f"ALTER TABLE {q}.t SET TAGS ('probe_domain_b', 'data_product' = 'probe')")
            return True, "INFO: the mixed key-only form was ACCEPTED here (the Job run rejected it)"
        except Exception as e:  # noqa: BLE001
            return True, "INFO: the mixed key-only form is rejected, as in the Job run: " + " ".join(str(e).split())[:120]

    @probe("certification_tag_syntax")
    def _():
        spark.sql(f"SET TAG ON TABLE {q}.t `system.certification_status` = `certified`")
        return True, "SET TAG ON TABLE with system.certification_status was accepted (certifying needs this privilege: you have it)"

    for tbl in ("system.access.table_lineage", "system.access.column_lineage", "system.billing.usage"):
        @probe(f"system_table[{tbl}]")
        def _(tbl=tbl):
            n = len(_first(spark, f"SELECT * FROM {tbl} LIMIT 1"))
            return True, f"readable ({n} sample row)"

    import urllib.request
    for label, url in (("pypi.org", "https://pypi.org"), ("example.com", "https://example.com"), ("ntfy.sh (alert webhook candidate)", "https://ntfy.sh")):
        @probe(f"outbound_https[{label}]")
        def _(url=url):
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "workspace-probe"}), timeout=8) as r:
                return True, f"HTTP {r.status}"

    emit("MANUAL", "sql_alerts", "SQL > Alerts: can you create one on a query and add an email destination? (not probe-able from code)")
    emit("MANUAL", "app_user_authorization", "Compute > Apps > your app > Edit > look for 'user authorization' / on-behalf-of scopes (needed for row-level security in the app)")
    emit("MANUAL", "file_arrival_trigger_on_a_volume", "Probe T1 (docs/WORKSPACE_TEST_PLAN.md Phase 9): Jobs > a throwaway Job > Add trigger > File arrival, URL = a scratch folder in a Volume. Is it accepted?")
    emit("MANUAL", "file_arrival_for_replaced_files_and_subfolders", "Probes T2 and T3 (Phase 9): does the trigger fire when an existing file is OVERWRITTEN, and when a file lands in a SUBfolder of the watched path?")
    emit("MANUAL", "shortest_schedule", "Probe T4 (Phase 9): Jobs > Add schedule > cron every 5 minutes (then every minute). What is the shortest interval Free Edition accepts?")
    emit("MANUAL", "failure_email_arrives", "Probe T5 = test N6 (Phase 8): does the on_failure e-mail actually arrive on Free Edition, and how long after the failure?")
    emit("MANUAL", "catalog_explorer_lineage_tab", "Catalog Explorer > a gold table > Lineage tab (also for a silver table and a metric view): is it shown, table level and column level? (the Delta and lineage lab, step 8)")
    emit("INFO", "catalog_publish_prerequisite", "tools/catalog_tool.py publish needs an account-level Discover page; Databricks documents Free Edition as having no account console or account-level APIs, so expect this to be unavailable: confirm in the UI")


def main(argv):
    argv = list(argv)
    catalog, keep = None, "--keep" in argv
    for i, a in enumerate(argv):
        if a == "--catalog" and i + 1 < len(argv):
            catalog = argv[i + 1]
        elif a.startswith("--catalog="):
            catalog = a.split("=", 1)[1]
    if not catalog:
        raise SystemExit("usage: run_tool.py probe --catalog <catalog> [--keep]")
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    if catalog != "spark_catalog":
        spark.sql(f"USE CATALOG {catalog}")
    tally = {}

    def emit(status, name, detail):
        tally[status] = tally.get(status, 0) + 1
        print(f"  {status:<6} {name}: {detail}")

    print(f"workspace probe, catalog {catalog}, scratch schema {SCHEMA}")
    try:
        run_probes(spark, catalog, emit)
    finally:
        if not keep:
            try:
                spark.sql(f"DROP SCHEMA IF EXISTS {catalog + '.' if catalog != 'spark_catalog' else ''}{SCHEMA} CASCADE")
                print(f"  (scratch schema {SCHEMA} dropped)")
            except Exception as e:  # noqa: BLE001
                print(f"  could not drop {SCHEMA}: {_msg(e)}. Drop it by hand: DROP SCHEMA {catalog}.{SCHEMA} CASCADE")
    print("probe summary: " + ", ".join(f"{k} {v}" for k, v in sorted(tally.items())))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
