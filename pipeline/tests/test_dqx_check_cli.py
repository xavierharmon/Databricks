"""Tier A (needs pyspark installed, no Spark session): the DQX shadow tool's behaviour when DQX is missing, and which entities it covers.

A missing OPTIONAL library must not turn a data run red (exit 0 with a clear message) unless the caller asks for that (--require-dqx).
The entity list must follow the contracts: every silver contract that has a source contract is compared, nothing is hard-coded.
"""
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
PIPELINE = Path(__file__).resolve().parent.parent
for p in (PIPELINE / "src", PIPELINE, PIPELINE / "tools"):
    sys.path.insert(0, str(p))
import dqx_check                                             # noqa: E402
from lakehouse.contract_store import load_contracts          # noqa: E402
from lib.contracts import cprops, main_object                # noqa: E402


@pytest.fixture()
def no_dqx(monkeypatch):
    monkeypatch.setattr(dqx_check, "dqx_status", lambda: (False, "ModuleNotFoundError: no module named databricks.labs.dqx"))


def test_without_dqx_the_tool_says_so_and_exits_zero(no_dqx, capsys):
    assert dqx_check.main(["--pipeline-root", "/x", "--local-mode"]) == 0
    out = capsys.readouterr().out
    assert "DQX NOT AVAILABLE" in out and "nothing was compared" in out and "databricks-labs-dqx==" in out


def test_with_require_dqx_a_missing_library_is_a_failure(no_dqx):
    assert dqx_check.main(["--pipeline-root", "/x", "--local-mode", "--require-dqx"]) == 1


def test_every_silver_contract_with_a_source_is_in_scope_and_the_filters_work():
    cs = load_contracts(str(PIPELINE / "contracts"))
    allp = dqx_check.entities_for(cs, ["fbl", "tix"])
    assert len(allp) == len([c for c in cs.layer("silver") if c.get("dataProduct") in ("fbl", "tix")]) >= 10
    assert {p for p, *_ in allp} == {"fbl", "tix"}
    only = dqx_check.entities_for(cs, ["fbl"], {"team", "player"})
    assert sorted(e for _, e, *_ in only) == ["player", "team"]
    for product, ent, sv, src in allp:
        assert cprops(main_object(sv)).get("entity") == ent and cprops(main_object(src)).get("entity") == ent
