"""Tier A (no Spark): what Genie and the catalog read must say something.

Why: Genie answers from comments, display names and descriptions. A description that only repeats the column name ("sale type" for sale_type) adds nothing,
and the governance tool skips those on purpose, so a table full of them reaches Unity Catalog with no column comments at all. Before this test existed,
all 114 tix gold columns were like that and nothing failed. These tests keep the gain: they fail when someone adds a column without saying what it means.
Scope: the products the runner builds (fbl, tix). The Lahman contracts are not runnable and are left out on purpose.
"""
import importlib.util
import sys
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
TOOLS = PIPELINE / "tools"
if not (TOOLS / "governance_sql.py").exists():
    pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)", allow_module_level=True)

from lakehouse.contract_store import load_contracts            # noqa: E402
from lib.contracts import cprops, load_metric_view_definition, main_object  # noqa: E402

PRODUCTS = ("fbl", "tix")
VIEW_FOLDERS = (PIPELINE / "sql" / "fbl" / "metric_views", PIPELINE / "sql" / "tix" / "metric_views")


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


G = _load("governance_sql_for_descriptions", TOOLS / "governance_sql.py")
CS = load_contracts(str(PIPELINE / "contracts"))


def _weak(layer):
    out = []
    for product in PRODUCTS:
        for c in CS.layer(layer, product):
            for p in main_object(c).get("properties", []):
                if G.is_placeholder(p["name"], p.get("description")):
                    out.append(f"{c['id']}.{p['name']}")
    return out


def test_every_gold_column_has_a_real_description():
    weak = _weak("gold")
    assert not weak, f"{len(weak)} gold columns only repeat their name (write them in tools/tix_gold_descriptions.py for tix, or in the fbl contract): {weak[:6]}"


def test_every_semantic_property_has_a_real_description():
    weak = _weak("semantic")
    assert not weak, f"{len(weak)} semantic properties only repeat their name: {weak[:6]}"


def test_every_metric_view_field_and_measure_has_a_comment_and_a_display_name():
    missing = []
    for folder in VIEW_FOLDERS:
        for f in sorted(folder.glob("*.sql")):
            spec = load_metric_view_definition(f.read_text())
            for item in (spec.get("fields") or spec.get("dimensions") or []) + (spec.get("measures") or []):
                for key in ("comment", "display_name"):
                    if not str(item.get(key) or "").strip():
                        missing.append(f"{f.name}:{item['name']} has no {key}")
    assert not missing, f"Unity Catalog column comments for a metric view come from its YAML: {missing[:6]}"


def test_the_generator_descriptions_cover_every_tix_gold_column_and_nothing_else():
    sys.path.insert(0, str(TOOLS))
    try:
        import build_tix_contracts as B
        import tix_gold_descriptions as D
    finally:
        sys.path.remove(str(TOOLS))
    problems = []
    for name, g in B.GOLD.items():
        cols = {c for c, _ in g["cols"]}
        described = set(D.DESCRIPTIONS.get(name, {}))
        if cols - described:
            problems.append(f"{name}: no description for {sorted(cols - described)}")
        if described - cols:
            problems.append(f"{name}: describes columns that do not exist {sorted(described - cols)}")
    problems += [f"{n}: described but not a gold table" for n in D.DESCRIPTIONS if n not in B.GOLD]
    assert not problems, problems


def test_the_contract_files_match_what_the_generator_writes_for_descriptions():
    """A hand edit to a generated tix gold contract would be overwritten by the next rebuild: catch it now."""
    sys.path.insert(0, str(TOOLS))
    try:
        import build_tix_contracts as B
    finally:
        sys.path.remove(str(TOOLS))
    stale = []
    for name, g in B.GOLD.items():
        want = {p["name"]: p["description"] for p in main_object(B.gold_contract(name, g))["properties"]}
        have = {p["name"]: p.get("description") for p in main_object(CS.by_id[f"tix.gold.{name}"])["properties"]}
        stale += [f"tix.gold.{name}.{k}" for k in want if have.get(k) != want[k]]
    assert not stale, f"contract file differs from the generator (rebuild with tools/build_tix_contracts.py): {stale[:6]}"
