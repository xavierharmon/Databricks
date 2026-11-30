"""Tier A: the audits themselves are pinned, so deleting or weakening one cannot happen silently.

Golden numbers pin what the pipeline PRODUCES; this pins what the pipeline CHECKS. A gold table with its unique-key audit deleted still
produces the same counts and sums, so nothing else would notice. Changing an audit on purpose is fine: regenerate the file
(LAKEHOUSE_UPDATE_GOLDEN=1 python -m pytest tests/test_rule_inventory.py), read the diff, and have someone else approve it in the pull request.
"""
import json
import os
from collections import Counter
from pathlib import Path

import pytest

from lib.contracts import compile_all_rules, layer_of

PATH = Path(__file__).resolve().parent / "golden" / "rule_inventory.json"


def actual(contract_set):
    rules = compile_all_rules(contract_set)
    return {"rules": {f"{l}|{t}|{a}": n for (l, t, a), n in sorted(Counter((r["layer"], r["rule_type"], r["action"]) for r in rules).items())},
            "contracts": {f"{p}|{l}": n for (p, l), n in sorted(Counter((c.get("dataProduct"), layer_of(c)) for c in contract_set.contracts).items())}}


def test_the_audits_match_the_pinned_inventory(contract_set):
    got = actual(contract_set)
    if os.environ.get("LAKEHOUSE_UPDATE_GOLDEN") == "1":
        data = json.loads(PATH.read_text())
        data.update(got)
        PATH.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
        pytest.skip("rule_inventory.json rewritten: review `git diff` before committing")
    want = json.loads(PATH.read_text())
    problems = []
    for section in ("rules", "contracts"):
        for k in sorted(set(want[section]) | set(got[section])):
            if want[section].get(k, 0) != got[section].get(k, 0):
                problems.append(f"{section} {k}: pinned {want[section].get(k, 0)}, now {got[section].get(k, 0)}")
    assert not problems, "the audits changed (deliberate? then regenerate and review):\n  " + "\n  ".join(problems)


def test_every_gold_table_still_has_a_uniqueness_and_a_not_null_audit(contract_set):
    """The two audits that stop duplicates and holes in gold. Pinned by name because losing one is the quietest way to weaken WAP."""
    rules = compile_all_rules(contract_set)
    tables = {r["table_name"] for r in rules if r["layer"] == "gold"}
    assert len(tables) >= 14
    for t in sorted(tables):
        kinds = {r["rule_type"] for r in rules if r["layer"] == "gold" and r["table_name"] == t}
        assert "unique" in kinds, f"gold table {t} has no uniqueness audit"
        assert "no_nulls" in kinds, f"gold table {t} has no not-null audit"
