#!/usr/bin/env python3
"""Deliver generated tix batches into the landing folder ONE AT A TIME, with a wait between them, and log every delivery.   (Update 17)

    run_tool.py --code-dir <.../code> drip --catalog pipeline_mlb_dev --src /Volumes/<cat>/bronze/landing/incr_generated \
        --dst /Volumes/<cat>/bronze/landing/incr/tix --first 1 --last 6 --wait-minutes 2 [--test-id T1]

Why: the live Job delivers every batch at once, so it never shows what the pipeline does when data keeps arriving. This tool plays the part of the
source system: for K in first..last it waits, copies batch K with the SAME copy logic as `stage --through K` (tools/stage_landing.deliver_batches:
hidden temporary name, then rename, so a run that starts mid-copy never reads a half file), writes a receipt file, and appends one row to
<catalog>.governance.incremental_test_log. The receipt is a small new file in <dst>/_receipts/ for a file arrival trigger to watch if that trigger
does not fire for replaced snapshot files (customer.csv, event.csv are overwritten in place) or for subfolders. The bronze stage reads only
<dst>/<entity>/, so receipts and temporary files are never read as data.
It never reads truth/ or answer_key/ and never deletes anything. Delivering batch 0 and emptying the landing folder is `stage --through 0 --reset`.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:                                                    # as a Job task the module is toolkit.stage_landing; in tests and on a laptop it is stage_landing
    from toolkit.stage_landing import available_batches, deliver_batches
except ImportError:                                     # pragma: no cover: which branch runs depends on how the file is imported
    from stage_landing import available_batches, deliver_batches

LOG_TABLE = "governance.incremental_test_log"
LOG_DDL = ("test_id STRING, batch INT, planned_wait_s DOUBLE, delivered_at TIMESTAMP, copy_seconds DOUBLE, "
           "files_copied INT, files_replaced INT, bytes BIGINT, method STRING")


def _q(s):
    return "'" + str(s).replace("'", "''") + "'"


def log_delivery(spark, catalog, row):
    """Append one row. delivered_at is the Spark clock (current_timestamp()), the same clock as gold_publish_log.published_at, so latencies subtract cleanly."""
    table = f"{catalog}.{LOG_TABLE}" if catalog else LOG_TABLE
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({LOG_DDL})")
    spark.sql(f"INSERT INTO {table} VALUES ({_q(row['test_id'])}, {int(row['batch'])}, {float(row['planned_wait_s'])}, current_timestamp(), "
              f"{float(row['copy_seconds'])}, {int(row['files_copied'])}, {int(row['files_replaced'])}, {int(row['bytes'])}, {_q(row['method'])})")


def write_receipt(dst, test_id, batch, info):
    """A new file per delivery (never overwritten), written atomically, AFTER the data files are in place."""
    folder = Path(dst) / "_receipts"
    folder.mkdir(parents=True, exist_ok=True)
    final = folder / f"{test_id}_batch_{batch:03d}.json"
    tmp = folder / f".{final.name}.tmp"
    tmp.write_text(json.dumps({"test_id": test_id, "batch": batch, "delivered_at_utc": datetime.now(timezone.utc).isoformat(), **info}))
    try:
        os.replace(tmp, final)
    except OSError:
        final.write_text(tmp.read_text())
        tmp.unlink()
    return final


def drip(src, dst, first, last, wait_seconds, test_id, spark=None, catalog=None, sleep=time.sleep, clock=time.monotonic, say=print):
    have = available_batches(src)
    missing = [k for k in range(first, last + 1) if k not in have]
    if missing:                                         # fail before the first wait, not after minutes of waiting
        raise SystemExit(f"batches {missing} are not in {src} (found {have}): generate more batches or lower --last")
    rows = []
    for k in range(first, last + 1):
        say(f"batch {k}: waiting {wait_seconds:g}s")
        sleep(wait_seconds)
        t0 = clock()
        r = deliver_batches(src, dst, [k])
        copy_s = clock() - t0
        method = "rename" if r["direct"] == 0 else ("direct" if r["renamed"] == 0 else "mixed")
        row = {"test_id": test_id, "batch": k, "planned_wait_s": wait_seconds, "copy_seconds": round(copy_s, 3), "files_copied": r["copied"],
               "files_replaced": r["replaced"], "bytes": r["bytes"], "method": method}
        write_receipt(dst, test_id, k, {key: row[key] for key in ("files_copied", "files_replaced", "bytes", "method")})
        if spark is not None:
            log_delivery(spark, catalog, row)
        say(f"batch {k}: {r['copied']} files ({r['replaced']} replaced snapshots), {r['bytes']} bytes, {method}, {copy_s:.2f}s")
        if method != "rename":
            say("  note: the volume refused the rename for some files, so they were copied directly (a run overlapping this copy could read a partial file)")
        rows.append(row)
    return rows


def main(argv=None, spark=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", help="the generator's --out folder (holds batches/); not needed with --init")
    ap.add_argument("--dst", required=True, help="landing folder for the product, e.g. <data-root>/tix")
    ap.add_argument("--init", action="store_true", help="only create <dst>/_receipts/ (a file arrival trigger needs the folder to exist; `stage --reset` deletes it), then stop")
    ap.add_argument("--catalog", help="catalog that holds governance.incremental_test_log; leave out to skip logging")
    ap.add_argument("--first", type=int, default=1, help="first batch to deliver (batch 0 is the history load: use `stage --through 0 --reset`)")
    ap.add_argument("--last", type=int, default=6)
    ap.add_argument("--wait-minutes", type=float, default=2.0, help="wait BEFORE each batch, so batch --first arrives this long after the task starts")
    ap.add_argument("--test-id", default=None, help="a label for this run; default: drip_<UTC timestamp>")
    a = ap.parse_args(argv)
    if a.init:
        (Path(a.dst) / "_receipts").mkdir(parents=True, exist_ok=True)
        print(f"created {Path(a.dst) / '_receipts'}")
        return 0
    if not a.src:
        raise SystemExit("--src is required (the generator's --out folder)")
    if a.first > a.last or a.first < 0 or a.wait_minutes < 0:
        raise SystemExit("need 0 <= --first <= --last and --wait-minutes >= 0")
    test_id = a.test_id or datetime.now(timezone.utc).strftime("drip_%Y%m%d_%H%M%S")
    if a.catalog and spark is None:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
    drip(a.src, a.dst, a.first, a.last, a.wait_minutes * 60, test_id, spark=spark, catalog=a.catalog)
    print(f"drip {test_id}: delivered batches {a.first}..{a.last}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
