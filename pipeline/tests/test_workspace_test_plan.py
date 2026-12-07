"""Tier A (no Spark): the one-off workspace test Job and its plan stay consistent with the code and with each other.

Why: the test Job is pasted into Databricks by hand, so nothing else checks it. A wrong tool name or a dependency cycle would be found only after
you spent the time. And a plan that names a task that no longer exists, or a Job that quietly gained --apply, should fail here, not in your workspace.
"""
import re
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
JOB = PIPELINE / "deploy" / "workspace_test.job.yml"
PLAN = PIPELINE / "docs" / "WORKSPACE_TEST_PLAN.md"
if not JOB.exists():
    pytest.skip("deploy/ is not present in this folder", allow_module_level=True)


def _job():
    return yaml.safe_load(JOB.read_text())["resources"]["jobs"]["tix_platform_workspace_test"]


def test_every_task_uses_a_registered_tool_and_dependencies_resolve_without_a_cycle():
    tools = set(re.findall(r'"(\w+)": \("toolkit\.', (PIPELINE / "run_tool.py").read_text()))
    job = _job()
    keys = [t["task_key"] for t in job["tasks"]]
    assert len(keys) == len(set(keys))
    for t in job["tasks"]:
        for d in t.get("depends_on", []):
            assert d["task_key"] in keys
        p = t["spark_python_task"]["parameters"]
        if t["spark_python_task"]["python_file"].endswith("run_tool.py"):
            assert p[p.index("--code-dir") + 2] in tools, t["task_key"]
    done = set()
    while len(done) < len(keys):
        ready = [t["task_key"] for t in job["tasks"] if t["task_key"] not in done and all(d["task_key"] in done for d in t.get("depends_on", []))]
        assert ready, "dependency cycle"
        done.update(ready)


def test_nothing_in_the_test_job_writes_or_certifies():
    flat = [x for t in _job()["tasks"] for x in t["spark_python_task"]["parameters"]]
    assert "--apply" not in flat, "the test Job must stay a dry run: applying is a deliberate step in the plan, after reading the output"
    assert "pipeline_mlb_dev" in " ".join(flat) and set(re.findall(r"pipeline_mlb_\w+", JOB.read_text())) == {"pipeline_mlb_dev"}


def test_every_job_parameter_a_task_uses_is_defined():
    job = _job()
    defined = {p["name"] for p in job["parameters"]}
    used = set(re.findall(r"\{\{job\.parameters\.(\w+)\}\}", JOB.read_text()))
    assert used <= defined, f"used but not defined: {used - defined}"


def test_the_rerun_task_is_an_exact_copy_of_the_real_pipeline_task():
    real = {t["task_key"]: t for t in yaml.safe_load((PIPELINE / "resources" / "tix_platform.job.yml").read_text())["resources"]["jobs"]["tix_platform"]["tasks"]}["pipeline"]
    mine = {t["task_key"]: t for t in _job()["tasks"]}["pipeline_rerun"]
    assert real["spark_python_task"] == mine["spark_python_task"], "the survive-the-publish test is only meaningful if it runs the same pipeline step"


def test_the_plan_names_every_task_of_the_test_job_and_the_probe_lines_it_tells_you_to_read():
    text = PLAN.read_text()
    for t in _job()["tasks"]:
        assert f"`{t['task_key']}`" in text, f"the plan does not mention {t['task_key']}"
    src = (PIPELINE / "tools" / "probe_workspace.py").read_text()
    for name in re.findall(r"`(\w+)`", text):
        if name in ("metric_view_with_measure", "comments_survive_a_publish_style_overwrite", "certification_tag_syntax", "measure_return_types",
                    "row_filter_on_a_table", "column_mask", "metric_view_honours_the_row_filter"):
            assert name in src, f"the plan tells you to read a probe line that does not exist: {name}"
