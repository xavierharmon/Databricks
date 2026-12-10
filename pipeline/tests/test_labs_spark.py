"""Tier B (local Spark, fast): every reference SQL in docs/labs/genie/questions.csv runs against tables with the REAL gold schemas.

It does not load data. It creates empty gold tables from the gold contracts (physicalName and physicalType), runs each gold_sql, and checks
the result has exactly the columns the CSV promises. That catches a renamed or dropped gold column, a typo in a reference SQL, and a
changed output shape, in seconds, without running the pipeline. The numbers themselves were checked once against a local run on the seed-7 fixture.
Never runs inside Databricks (it drops the schema `gold` of a throwaway session) and is skipped where docs/labs is absent.
"""
import csv
from pathlib import Path

import pytest
import yaml

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

from helpers import require_local_spark          # noqa: E402

PIPELINE = Path(__file__).resolve().parent.parent
if not (PIPELINE / "docs" / "labs" / "genie" / "questions.csv").exists():
    pytest.skip("no docs/labs: this looks like the synced Volume", allow_module_level=True)


def test_every_reference_sql_runs_and_has_the_promised_columns(spark):
    require_local_spark(spark)
    spark.sql("DROP SCHEMA IF EXISTS gold CASCADE")
    spark.sql("CREATE SCHEMA gold")
    for f in sorted((PIPELINE / "contracts").rglob("*.y*ml")):
        d = yaml.safe_load(f.read_text(encoding="utf-8")) or {}
        for s in d.get("schema", []) or []:
            pn = str(s.get("physicalName", ""))
            if pn.startswith("gold."):
                cols = ", ".join(f"`{p['name']}` {p['physicalType']}" for p in s["properties"])
                spark.sql(f"CREATE TABLE {pn} ({cols})")
    rows = list(csv.DictReader((PIPELINE / "docs" / "labs" / "genie" / "questions.csv").open(encoding="utf-8", newline="")))
    seen, bad = set(), []
    for r in rows:
        if not r["gold_sql"] or r["group"] in seen:
            continue
        seen.add(r["group"])
        try:
            cols = ",".join(spark.sql(r["gold_sql"].replace("{{catalog}}.gold.", "gold.")).columns)
        except Exception as e:      # noqa: BLE001
            bad.append((r["group"], f"does not run: {str(e)[:120]}"))
            continue
        if cols != r["expected_columns"]:
            bad.append((r["group"], f"columns {cols} != {r['expected_columns']}"))
    assert len(seen) == 23, f"expected 23 groups with reference SQL, found {len(seen)}"
    assert not bad, bad
    spark.sql("DROP SCHEMA IF EXISTS gold CASCADE")
