"""Golden fingerprints: pin what a pipeline run produces on FIXED input, beyond row counts.

Why not just row counts: an audit (or a count) can only catch what it describes. A gold transform that keeps every key and every row but
computes one column wrongly passes every unique / not-null / reconcile audit and still publishes wrong numbers. Summing every integral and
decimal column of each gold table is a cheap fingerprint of the VALUES: it changes when a value changes, and it is exact (no floats).

Used by the tests (tests/test_*_pipeline.py) and by the post-run verification task (tools/verify_run.py), so the numbers live in one
file, tests/golden/golden.json, and a change to them is a reviewed change in Git.
"""
INTEGRAL = {"tinyint", "smallint", "int", "bigint"}


def column_sums(spark, table):
    df = spark.table(table)
    exprs = [f"CAST(coalesce(sum(`{f.name}`), 0) AS STRING) AS `{f.name}`" for f in df.schema.fields
             if f.dataType.simpleString() in INTEGRAL or f.dataType.simpleString().startswith("decimal")]
    return dict(df.selectExpr(*exprs).first().asDict()) if exprs else {}


def gold_snapshot(spark, tables, schema="gold"):
    return {"gold_rows": {t: spark.table(f"{schema}.{t}").count() for t in sorted(tables)},
            "gold_sums": {t: column_sums(spark, f"{schema}.{t}") for t in sorted(tables)}}


def silver_snapshot(spark, run_id):
    st = spark.table("governance.dq_table_stats").where(f"layer = 'silver' AND run_id = '{run_id}'")
    rows = st.collect()
    return {"silver_rejected": {r.table_name: r.rows_rejected for r in sorted(rows, key=lambda r: r.table_name)},
            "silver_rows_out": {r.table_name: r.rows_out for r in sorted(rows, key=lambda r: r.table_name)}}


def diff(expected, actual, path=""):
    """Human-readable differences between two nested dicts of plain values. Empty list = identical."""
    out = []
    for k in sorted(set(expected) | set(actual)):
        e, a, p = expected.get(k, "<missing>"), actual.get(k, "<missing>"), f"{path}{k}"
        if isinstance(e, dict) and isinstance(a, dict):
            out += diff(e, a, p + ".")
        elif str(e) != str(a):
            out.append(f"{p}: expected {e}, got {a}")
    return out
