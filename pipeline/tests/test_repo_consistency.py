"""Tier A (no Spark): the repo agrees with ITSELF. Each test below pins a gap that went unnoticed until a reviewer found it.

  * the README listed folders and files that no longer existed (data/lahman/, .github/, student/, tests/local_pipeline_check.py);
  * the bundle's catalog (mlb_dev) differed from the one every script and Job uses (pipeline_mlb_dev);
  * catalog pages and products pointed at contracts and views that did not exist (tix.semantic.mv_*, ticket_current_owner, ...);
  * a semantic contract's view definition must be one the sync actually ships to the Volume.
Nothing here needs Databricks. Skipped on the synced Volume copy, which has no README, bundle or catalog folder.
"""
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
CATALOG = "pipeline_mlb_dev"

if not (PIPELINE / "databricks.yml").exists():
    pytest.skip("not a repo checkout (no databricks.yml): this looks like the synced Volume", allow_module_level=True)


def test_the_bundle_uses_the_catalog_everything_else_uses():
    b = yaml.safe_load((PIPELINE / "databricks.yml").read_text())
    assert b["variables"]["catalog"]["default"] == CATALOG
    assert b["targets"]["dev"]["variables"]["catalog"] == CATALOG
    for target in ("dev", "staging", "prod"):
        assert not b["targets"][target]["variables"]["catalog"].startswith("mlb_"), f"{target} still points at a Lahman-era catalog name"
    assert CATALOG in (PIPELINE / "docs" / "RUNBOOK.md").read_text(), "the RUNBOOK must name the same catalog"


def test_every_path_in_the_readme_layout_block_exists():
    text = (PIPELINE / "README.md").read_text()
    block = text.split("## Layout")[1].split("```")[1]
    paths = [line.split()[0] for line in block.strip().splitlines() if line.strip()]
    assert len(paths) > 10, "the layout block was not parsed"
    missing = []
    for entry in paths:
        for p in entry.rstrip(",").split(";")[0].split(","):
            if p and not (PIPELINE / p.rstrip("/")).exists():
                missing.append(p)
    assert not missing, f"README layout names paths that do not exist: {missing}"


def test_the_readme_does_not_describe_things_that_are_gone():
    text = (PIPELINE / "README.md").read_text()
    for gone in (".github/workflows", "student/contracts", "tests/local_pipeline_check.py", "tests/check_runner.py", "ardoq/"):
        assert gone not in text.replace("(`.github/`", ""), f"the README still mentions {gone}, which is not in the repo"


def test_the_catalog_points_only_at_things_that_exist():
    r = subprocess.run([sys.executable, str(PIPELINE / "tools" / "catalog_tool.py"), "lint"], cwd=PIPELINE, capture_output=True, text=True)
    out = r.stdout + r.stderr
    assert r.returncode == 0 and re.search(r"0 errors, 0 warnings", out), out[-1500:]


def test_every_semantic_contract_points_at_a_definition_the_sync_ships():
    from lib.contracts import ContractSet, cprops, layer_of, main_object, parse_yaml
    sync = yaml.safe_load((PIPELINE / "deploy" / "sync.yml").read_text())
    entries = [e for e in sync["sync"] if e.get("kind") == "definitions"]
    assert len(entries) == 1, "deploy/sync.yml must have exactly one metric view definitions entry"
    shipped = {Path(x).as_posix() for x in (entries[0]["src"] if isinstance(entries[0]["src"], list) else [entries[0]["src"]])}
    assert shipped, "deploy/sync.yml has no metric view definitions entry"
    checked = 0
    for f in sorted((PIPELINE / "contracts").rglob("*.y*ml")):
        c = parse_yaml(f.read_text())
        if layer_of(c) != "semantic":
            continue
        d = Path(cprops(main_object(c))["definition"])
        assert (PIPELINE / d).exists(), f"{c['id']}: definition {d} does not exist"
        if c.get("dataProduct") in ("fbl", "tix"):          # the Lahman views are shipped by the same entry but are reference only
            assert d.parent.as_posix() in shipped, f"{c['id']}: {d.parent} is not in deploy/sync.yml, so the view would never reach the Volume"
        checked += 1
    assert checked >= 5, "too few semantic contracts were checked"


def _tix_job():
    return yaml.safe_load((PIPELINE / "resources" / "tix_platform.job.yml").read_text())["resources"]["jobs"]["tix_platform"]


def test_tix_platform_job_export_is_internally_consistent():
    import re
    sys.path.insert(0, str(PIPELINE))
    src = (PIPELINE / "run_tool.py").read_text()
    tools = set(re.findall(r'"(\w+)": \("toolkit\.', src))
    job = _tix_job()
    keys = [t["task_key"] for t in job["tasks"]]
    assert len(keys) == len(set(keys)), "duplicate task_key"
    for t in job["tasks"]:
        for d in t.get("depends_on", []):
            assert d["task_key"] in keys, f"{t['task_key']} depends on missing task {d['task_key']}"
        params = t["spark_python_task"]["parameters"]
        if t["spark_python_task"]["python_file"].endswith("run_tool.py"):
            tool = params[params.index("--code-dir") + 2]    # run_tool.py --code-dir <dir> <tool> ...
            assert tool in tools, f"{t['task_key']}: unknown tool {tool}"
    done = set()
    while len(done) < len(keys):    # cycle check: every round must finish at least one task
        ready = [t["task_key"] for t in job["tasks"] if t["task_key"] not in done and all(d["task_key"] in done for d in t.get("depends_on", []))]
        assert ready, "dependency cycle in the job"
        done.update(ready)


def test_tix_platform_job_uses_one_catalog():
    text = (PIPELINE / "resources" / "tix_platform.job.yml").read_text()
    import re
    names = set(re.findall(r"pipeline_mlb_\w+", text))
    assert names == {"pipeline_mlb_dev"}, f"job mentions more than one catalog: {names}"
