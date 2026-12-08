"""Tier A (no Spark): `verify --fixture seed7` is used exactly when `generate` produces the golden input, and never otherwise.

Why: tests/golden/golden.json pins the numbers of the DEFAULT seed-7 generator. The tix-platform Job's `generate` task uses other settings (strong signal,
more orders, other intervals), so comparing that run to the golden numbers would fail for good reasons, while leaving --fixture off when the data IS the
fixture would silently skip the only business-number check. This was an open item since Update 9; Update 14 decided it (no --fixture) and this test keeps
the decision honest: change `generate` and the test tells you whether `verify` needs --fixture now.
"""
import ast
import json
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
JOB = PIPELINE / "resources" / "tix_platform.job.yml"
GEN = PIPELINE / "tools" / "generate_tix_data.py"
GOLDEN = PIPELINE / "tests" / "golden" / "golden.json"
if not (JOB.exists() and GEN.exists() and GOLDEN.exists()):
    pytest.skip("resources/, tools/ or tests/golden are not in this folder (the synced Volume keeps them elsewhere)", allow_module_level=True)


def _tasks():
    return {t["task_key"]: t["spark_python_task"]["parameters"] for t in yaml.safe_load(JOB.read_text())["resources"]["jobs"]["tix_platform"]["tasks"]}


def _generator_defaults():
    out = {}
    for node in ast.walk(ast.parse(GEN.read_text())):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "add_argument" and node.args and isinstance(node.args[0], ast.Constant):
            flag = node.args[0].value
            for kw in node.keywords:
                if kw.arg == "default" and isinstance(kw.value, ast.Constant):
                    out[flag] = kw.value.value
    return out


def _is_default(value, default):
    try:
        return float(value) == float(default)
    except (TypeError, ValueError):
        return str(value) == str(default)


def _generate_is_the_golden_input(params):
    defaults, given = _generator_defaults(), {}
    for i, a in enumerate(params):
        if a.startswith("--") and i + 1 < len(params):
            given[a] = params[i + 1]
    assert given.get("--seed") == "7", "the golden numbers are for seed 7"
    differing = {k: v for k, v in given.items() if k not in ("--out", "--seed") and not _is_default(v, defaults.get(k))}
    return not differing, differing


def test_the_golden_file_says_what_input_it_is_for():
    assert "seed 7 (all other options default)" in json.loads(GOLDEN.read_text())["_fixture"], "this test assumes golden.json is for the default generator"


def test_the_generator_defaults_could_be_read():
    d = _generator_defaults()
    assert d.get("--seed") == 7 and "--signal" in d and "--batch-rate" in d


def test_verify_has_fixture_only_if_generate_is_the_golden_input():
    tasks = _tasks()
    golden_input, differing = _generate_is_the_golden_input(tasks["generate"])
    has_fixture = "--fixture" in tasks["verify"]
    if has_fixture:
        assert golden_input, f"verify uses --fixture but generate differs from the golden input in {differing}: the golden numbers would fail for good reasons"
    else:
        assert not golden_input, "generate is exactly the golden input: add '--fixture seed7' to verify, or the business-number check never runs"


def test_the_decision_is_recorded_in_the_job_file_when_verify_has_no_fixture():
    text = JOB.read_text()
    if "--fixture" not in _tasks()["verify"]:
        assert "VERIFY FIXTURE" in text, "say in the Job file why verify has no --fixture"


def test_the_check_can_fail():
    """Break it on purpose: a generate that looks like the default must be seen as the golden input, and one that does not must not."""
    defaults = _generator_defaults()
    as_default = ["--out", "x", "--seed", "7", "--batches", str(defaults["--batches"]), "--signal", str(defaults["--signal"])]
    assert _generate_is_the_golden_input(as_default)[0]
    assert not _generate_is_the_golden_input(as_default + ["--batch-rate", "50"])[0]
