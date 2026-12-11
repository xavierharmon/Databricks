"""Write the rejected rows of a run back out, one CSV per entity, WITH the reasons, so the source can fix them.

    run_tool.py --code-dir <.../code> outbox --catalog pipeline_mlb_dev --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline [--run-id ID]
    options: --entities team,player  --force (write again for a run already written)  --max-rows 100000  --local-mode

Reads governance.dq_quarantine (rows with disposition 'rejected' and status 'open'), joins the rule descriptions from governance.dq_rules, and writes
<pipeline-root>/outbox/<entity>/<run_id>_rejects.csv plus a line in governance.dq_outbox_log. It never changes the quarantine rows or any other table.
Without --run-id it uses the latest run that has open rejects. See src/lib/dq_outbox.py for the file layout and what it deliberately does not do.
"""
import argparse
import sys

from lib.dq_outbox import write_outbox


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="")
    p.add_argument("--pipeline-root", required=True)
    p.add_argument("--run-id", default="")
    p.add_argument("--entities", default="")
    p.add_argument("--force", action="store_true")
    p.add_argument("--max-rows", type=int, default=100000)
    p.add_argument("--local-mode", action="store_true")
    a = p.parse_args(argv)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    if not a.local_mode:
        if not a.catalog:
            p.error("--catalog is required (or --local-mode)")
        spark.sql(f"USE CATALOG {a.catalog}")
    res = write_outbox(spark, a.pipeline_root.rstrip("/"), a.run_id or None,
                       {x.strip() for x in a.entities.split(",") if x.strip()} or None, a.force, a.max_rows)
    print(f"outbox: {sum(r['rows'] for r in res)} rows in {sum(1 for r in res if r['action'] == 'written')} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
