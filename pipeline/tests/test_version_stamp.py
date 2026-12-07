"""The version stamp: what the sync WRITES must be what the tests task and --require-tested READ.

Why this file exists: `--require-tested` failed in the real workspace with "no VERSION.json" although the file was there. The sync writes the key
`content_fingerprint`; lib.test_log.code_version() read `fingerprint`; and the test fixture wrote `fingerprint` too, so the code and its tests agreed
with each other and neither had ever seen a file the real sync produced. These tests run the real sync and read its real output.
Tier A: no Spark.
"""
import json
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def synced(tmp_path_factory):
    if not (PIPELINE / "tools" / "sync_to_volume.py").exists():
        pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)")
    dest = tmp_path_factory.mktemp("volume")
    r = subprocess.run([sys.executable, str(PIPELINE / "tools" / "sync_to_volume.py"), "--dest", str(dest)],
                       cwd=PIPELINE, capture_output=True, text=True)
    assert r.returncode == 0, f"sync failed:\n{r.stdout}\n{r.stderr}"
    return dest


def test_code_version_reads_the_stamp_the_real_sync_writes(synced):
    from lib import test_log
    stamp = json.loads((synced / "VERSION.json").read_text())
    assert stamp.get(test_log.VERSION_KEY), f"the sync's VERSION.json has no {test_log.VERSION_KEY!r}: keys are {sorted(stamp)}"
    assert test_log.code_version(str(synced)) == stamp[test_log.VERSION_KEY] != ""


def test_code_version_is_empty_only_when_there_is_no_usable_stamp(tmp_path):
    from lib import test_log
    assert test_log.code_version(str(tmp_path)) == ""                                   # no file: a local checkout
    (tmp_path / "VERSION.json").write_text("not json")
    assert test_log.code_version(str(tmp_path)) == ""                                   # unreadable
    (tmp_path / "VERSION.json").write_text(json.dumps({"fingerprint": "an-invented-key"}))
    assert test_log.code_version(str(tmp_path)) == ""                                   # the wrong key must not count as a version


def test_the_skip_count_includes_collection_time_skips(tmp_path):
    """The Job's audit row said 17 skipped while pytest said 19: module-level skips never reached the counter."""
    if not (PIPELINE / "tools" / "run_tests.py").exists():
        pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)")
    (tmp_path / "test_a.py").write_text("import pytest\npytest.importorskip('no_such_module_xyz')\ndef test_never(): pass\n")
    (tmp_path / "test_b.py").write_text("import pytest\ndef test_ok(): pass\n@pytest.mark.skip\ndef test_skip(): pass\n")
    script = textwrap.dedent(f"""
        import sys, pytest
        sys.path.insert(0, {str(PIPELINE / 'tools')!r})
        import run_tests
        c = run_tests._Count()
        pytest.main([{str(tmp_path)!r}, '-q', '-p', 'no:cacheprovider', '--rootdir', {str(tmp_path)!r}], plugins=[c])
        print(c.passed, c.skipped)
    """)
    r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, cwd=tmp_path)
    assert r.stdout.strip().splitlines()[-1] == "1 2", r.stdout + r.stderr          # 1 passed; skipped = the module (1) + the marked test (1)


def test_the_synced_zip_ships_the_tools_and_modules_the_job_imports(synced):
    """A tool that exists in the repo but not in lakehouse.zip fails only inside a Job ("No module named toolkit.run_tests" once did)."""
    import zipfile
    names = set(zipfile.ZipFile(synced / "code" / "lakehouse.zip").namelist())
    expected = {"toolkit/run_tests.py", "toolkit/verify_run.py", "toolkit/probe_workspace.py", "lib/publish_guard.py", "lib/test_log.py",
                "lakehouse/stages/gold.py"}
    assert not expected - names, f"missing from lakehouse.zip: {sorted(expected - names)}"
    import re
    registered = set(re.findall(r'"toolkit\.(\w+)"', (PIPELINE / "run_tool.py").read_text()))
    assert not {f"toolkit/{m}.py" for m in registered} - names, "run_tool.py registers a tool that the zip does not contain"
