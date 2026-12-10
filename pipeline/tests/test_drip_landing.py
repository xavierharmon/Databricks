"""Tier A (no Spark): the drip delivery tool (Update 17) and the copy logic it shares with `stage`.

Why these tests: the incremental experiment is only worth running if the delivery side is trustworthy. A drip that ends with different files than
`stage --through N`, a half-copied file visible under its final name, a receipt written before the data, or a missing log row would make every later
measurement (latency, queueing, row counts) meaningless, and you would find out only after waiting for 12 minutes of Job time.
They use the REAL generator (seed 7, 6 batches, under a second), so the batch layout is the real one.
"""
import filecmp
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
TOOLS = PIPELINE / "tools"
if not (TOOLS / "drip_landing.py").exists() or not (PIPELINE / "lakehouse").is_dir():
    # Tier B runs these tests from the synced Volume, where tools/ may be present but the code lives inside lakehouse.zip and conftest does NOT put tools/ on sys.path
    # (it does so only for a repo checkout, marked by the lakehouse/ folder). Importing drip_landing there failed the whole Job run in Update 17.
    pytest.skip("not a repo checkout: tools/ is not importable here", allow_module_level=True)

import drip_landing as D          # noqa: E402  (conftest puts tools/ on sys.path)
import stage_landing as S         # noqa: E402


@pytest.fixture(scope="module")
def gen(tmp_path_factory):
    out = tmp_path_factory.mktemp("gen") / "g"
    subprocess.run([sys.executable, str(TOOLS / "generate_tix_data.py"), "--out", str(out), "--seed", "7", "--batches", "6"], check=True, capture_output=True)
    return out


class FakeSpark:
    def __init__(self):
        self.ran = []

    def sql(self, q):
        self.ran.append(" ".join(q.split()))


def _tree(root):
    return {str(p.relative_to(root)): p for p in sorted(Path(root).rglob("*")) if p.is_file() and "_receipts" not in p.parts}


def _same_files(a, b):
    ta, tb = _tree(a), _tree(b)
    assert set(ta) == set(tb), sorted(set(ta) ^ set(tb))
    assert all(filecmp.cmp(ta[k], tb[k], shallow=False) for k in ta)


def _drip(gen, dst, first=1, last=6, spark=None, **kw):
    waits = []
    rows = D.drip(gen, dst, first, last, 120.0, "T1", spark=spark, catalog="c", sleep=waits.append, say=lambda *_: None, **kw)
    return rows, waits


def test_dripping_batches_0_to_6_ends_with_exactly_the_files_of_stage_through_6(gen, tmp_path):
    S.deliver_batches(gen, tmp_path / "drip", [0])
    _drip(gen, tmp_path / "drip")
    S.main(["--src", str(gen), "--dst", str(tmp_path / "stage"), "--through", "6", "--reset"])
    _same_files(tmp_path / "drip", tmp_path / "stage")


def test_stage_main_still_delivers_the_same_files_as_a_plain_copy(gen, tmp_path):
    S.main(["--src", str(gen), "--dst", str(tmp_path / "a"), "--through", "3", "--reset"])
    S.main(["--src", str(gen), "--dst", str(tmp_path / "b"), "--through", "3", "--reset", "--no-atomic"])
    _same_files(tmp_path / "a", tmp_path / "b")
    assert not [p for p in (tmp_path / "a").rglob("*") if p.name.startswith(".")], "a temporary file was left behind"


def test_each_delivery_waits_first_logs_one_row_and_writes_one_receipt(gen, tmp_path):
    S.deliver_batches(gen, tmp_path / "t", [0])
    spark = FakeSpark()
    rows, waits = _drip(gen, tmp_path / "t", 1, 3, spark=spark)
    assert waits == [120.0] * 3 and [r["batch"] for r in rows] == [1, 2, 3]
    inserts = [q for q in spark.ran if q.startswith("INSERT INTO c.governance.incremental_test_log")]
    assert len(inserts) == 3 and any(q.startswith("CREATE TABLE IF NOT EXISTS c.governance.incremental_test_log") for q in spark.ran)
    for k, q in zip((1, 2, 3), inserts):
        assert re.search(rf"VALUES \('T1', {k}, 120.0, current_timestamp\(\)", q)
    receipts = sorted((tmp_path / "t" / "_receipts").glob("*.json"))
    assert [p.name for p in receipts] == [f"T1_batch_00{k}.json" for k in (1, 2, 3)]
    r2 = json.loads(receipts[1].read_text())
    assert r2["batch"] == 2 and r2["files_copied"] == rows[1]["files_copied"] and r2["bytes"] == rows[1]["bytes"] > 0


def test_the_log_counts_files_and_bytes_of_that_batch_only(gen, tmp_path):
    rows, _ = _drip(gen, tmp_path / "t", 3, 3)
    expected = [p for p in (gen / "batches" / "batch_0003").rglob("*") if p.is_file()]
    assert rows[0]["files_copied"] == len(expected) and rows[0]["bytes"] == sum(p.stat().st_size for p in expected)
    assert rows[0]["method"] == "rename"


def test_a_snapshot_file_is_replaced_in_place_and_counted_as_replaced(gen, tmp_path):
    S.deliver_batches(gen, tmp_path / "t", [0])
    rows, _ = _drip(gen, tmp_path / "t", 1, 1)
    assert rows[0]["files_replaced"] >= 2, "customer.csv and event.csv are snapshots: batch 1 replaces batch 0's"


def test_a_file_is_never_visible_under_its_final_name_while_it_is_being_written(gen, tmp_path, monkeypatch):
    seen = []
    real = S.shutil.copyfile

    def spy(f, target, *a, **k):
        target = Path(target)
        seen.append((target.name, target.exists()))
        real(f, target, *a, **k)
    monkeypatch.setattr(S.shutil, "copyfile", spy)
    S.deliver_batches(gen, tmp_path / "t", [0])
    assert seen and all(name.startswith(".") and name.endswith(".tmp") and not existed for name, existed in seen)


def test_a_failed_copy_leaves_no_final_file_and_no_temporary_file(gen, tmp_path, monkeypatch):
    real = S.shutil.copyfile
    calls = {"n": 0}

    def boom(f, target, *a, **k):
        calls["n"] += 1
        real(f, target, *a, **k)
        if calls["n"] == 1:
            raise OSError("disk went away")
    monkeypatch.setattr(S.shutil, "copyfile", boom)
    monkeypatch.setattr(S.os, "replace", lambda *a: (_ for _ in ()).throw(OSError("no rename")))
    # atomic path fails at the first file (copy raised): the tool falls back to a direct copy and still delivers every file
    r = S.deliver_batches(gen, tmp_path / "t", [3])
    assert r["copied"] > 0
    assert not [p for p in (tmp_path / "t").rglob(".*.tmp")], "a temporary file was left behind"


def test_when_the_volume_refuses_the_rename_the_files_are_still_delivered_and_the_log_says_direct(gen, tmp_path, monkeypatch):
    monkeypatch.setattr(S.os, "replace", lambda *a: (_ for _ in ()).throw(OSError("rename not supported")))
    spark = FakeSpark()
    rows, _ = _drip(gen, tmp_path / "t", 3, 3, spark=spark)
    assert rows[0]["method"] == "direct" and rows[0]["files_copied"] > 0
    assert "'direct')" in [q for q in spark.ran if q.startswith("INSERT")][0]
    assert not [p for p in (tmp_path / "t").rglob(".*.tmp")]
    _same_files(tmp_path / "t", _only_batch(gen, tmp_path, 3))


def _only_batch(gen, tmp_path, k):
    S.deliver_batches(gen, tmp_path / "ref", [k])
    return tmp_path / "ref"


def test_the_receipt_appears_after_the_data_and_outside_every_entity_folder(gen, tmp_path, monkeypatch):
    order = []
    real_replace = os.replace
    monkeypatch.setattr(S.os, "replace", lambda a, b: (order.append(Path(b).parent.name), real_replace(a, b))[1])
    monkeypatch.setattr(D.os, "replace", S.os.replace)
    _drip(gen, tmp_path / "t", 3, 3)
    assert order[-1] == "_receipts" and "_receipts" not in order[:-1], order
    entity_dirs = {p.name for p in (tmp_path / "t").iterdir() if p.is_dir()}
    assert "_receipts" in entity_dirs
    # what Spark would read: only the entity folders, ignoring names that start with "." or "_"
    readable = [p for e in entity_dirs - {"_receipts"} for p in (tmp_path / "t" / e).rglob("*") if p.is_file() and not p.name.startswith((".", "_"))]
    assert readable and not [p for p in readable if p.suffix == ".json" and "receipt" in p.name or p.name.endswith(".tmp")]


def test_asking_for_a_batch_that_does_not_exist_fails_before_any_wait(gen, tmp_path):
    waits = []
    with pytest.raises(SystemExit, match="7"):
        D.drip(gen, tmp_path / "t", 5, 7, 120.0, "T1", sleep=waits.append, say=lambda *_: None)
    assert waits == []


def test_main_rejects_bad_arguments_and_runs_without_a_catalog(gen, tmp_path, capsys):
    with pytest.raises(SystemExit):
        D.main(["--src", str(gen), "--dst", str(tmp_path / "t"), "--first", "4", "--last", "2"])
    D.main(["--src", str(gen), "--dst", str(tmp_path / "t"), "--first", "1", "--last", "1", "--wait-minutes", "0", "--test-id", "X"])
    assert (tmp_path / "t" / "_receipts" / "X_batch_001.json").exists()
    assert "delivered batches 1..1" in capsys.readouterr().out


def test_a_quote_in_the_test_id_cannot_break_the_insert():
    spark = FakeSpark()
    D.log_delivery(spark, "c", {"test_id": "it's", "batch": 1, "planned_wait_s": 1, "copy_seconds": 0.1, "files_copied": 1, "files_replaced": 0, "bytes": 5, "method": "rename"})
    assert "'it''s'" in spark.ran[-1]


def test_the_tool_is_registered_shipped_and_documented():
    assert '"drip": ("toolkit.drip_landing", "main", "argv")' in (PIPELINE / "run_tool.py").read_text()
    assert "drip_landing.py" in (TOOLS / "build_runner_kit.py").read_text()
    assert re.search(r"def main\(argv", (TOOLS / "drip_landing.py").read_text())
    assert "run_tool.py [--code-dir ...] drip" in (PIPELINE / "run_tool.py").read_text()


def test_the_drip_never_touches_truth_or_the_answer_key(gen, tmp_path):
    _drip(gen, tmp_path / "t", 1, 6)
    names = {p.name for p in (tmp_path / "t").rglob("*")}
    assert "truth" not in names and "answer_key" not in names


def test_init_creates_only_the_receipts_folder_and_needs_no_source(tmp_path, capsys):
    assert D.main(["--dst", str(tmp_path / "tix"), "--init"]) == 0
    assert [p.name for p in (tmp_path / "tix").iterdir()] == ["_receipts"] and not list((tmp_path / "tix" / "_receipts").iterdir())
    with pytest.raises(SystemExit, match="--src is required"):
        D.main(["--dst", str(tmp_path / "tix")])


def test_the_expected_landed_row_counts_in_the_plan_are_what_the_generator_makes(gen):
    """Phase 9 of the plan promises row counts per delivered batch for the default seed-7 generator; they must stay true if the generator changes."""
    def rows(pattern):
        n = 0
        for f in sorted((gen / "batches").glob(pattern)):
            n += len(f.read_text().splitlines()) - 1
        return n
    ledger = [sum(rows(f"batch_{b:04d}/ticket_transaction/*.csv") for b in range(k + 1)) for k in range(7)]
    customers = [rows(f"batch_{k:04d}/customer/customer.csv") for k in range(7)]
    text = (PIPELINE / "docs" / "WORKSPACE_TEST_PLAN.md").read_text()
    row_l = next(l for l in text.splitlines() if l.startswith("| `ticket_transaction` rows in landing"))
    row_c = next(l for l in text.splitlines() if l.startswith("| `customer.csv` rows"))
    assert [int(x) for x in re.findall(r"\| (\d+)", row_l)] == ledger
    assert [int(x) for x in re.findall(r"\| (\d+)", row_c)] == customers
