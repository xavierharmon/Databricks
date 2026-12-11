"""Tier A (no Spark, no DQX needed): the rule translator and the Job wiring for the DQX shadow check.

What can go wrong, and the test that pins it:
  * a rule type is translated into the WRONG DQX check (or the wrong criticality, or loses its identity): the per-type shape tests;
  * a rule type our contracts use has no translation and nobody notices: the guard over the REAL contracts (every type is translated OR listed with a reason);
  * the adapter quietly starts importing Spark or DQX and stops being cheap to test: the ast check;
  * the DQX version in the Job environment, the proof Job and the adapter drift apart (an unpinned or mismatched dependency in a Job is a run-time surprise);
  * the `dqx`/`outbox` tasks stop being report-only (something starts depending on them, or they stop depending on `pipeline`) or use the default environment.
Every wiring check is a function of a Job dict, so each also runs on a damaged copy and must complain.
"""
import ast
import copy
import re
import sys
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PIPELINE / "src"))
from lib import dqx_adapter as A                    # noqa: E402
from lib.contracts import compile_all_rules         # noqa: E402


def rule(rule_type, columns="c", expression="", action="quarantine", rid="R-1", description="a rule"):
    return {"rule_id": rid, "layer": "silver", "table_name": "t", "rule_type": rule_type, "columns": columns, "expression": expression,
            "action": action, "description": description, "owner": "o", "active": "Y"}


# --------------------------------------------------------------------------- per-type translation
def test_not_null_becomes_one_check_per_column_that_also_catches_blank_text():
    t = A.translate_rule(rule("not_null", "a, b"))
    assert t["status"] == "translated"
    assert [c["check"] for c in t["checks"]] == [
        {"function": "is_not_null_and_not_empty", "arguments": {"column": "a", "trim_strings": True}},
        {"function": "is_not_null_and_not_empty", "arguments": {"column": "b", "trim_strings": True}}]
    assert [c["name"] for c in t["checks"]] == ["R-1__a", "R-1__b"]


def test_no_nulls_star_needs_the_frame_columns_skips_exclusions_and_underscore_columns():
    r = rule("no_nulls", "*", "k2")
    assert A.translate_rule(r)["status"] == "unsupported"
    t = A.translate_rule(r, df_columns=["s", "k2", "_row_id", "n"])
    assert [c["check"]["arguments"]["column"] for c in t["checks"]] == ["s", "n"]
    assert {c["check"]["function"] for c in t["checks"]} == {"is_not_null"}


def test_allowed_values_range_and_custom_are_written_as_the_valid_condition_with_our_null_rules():
    av = A.translate_rule(rule("allowed_values", "bats", "'L','R','B'"))["checks"][0]["check"]
    assert av["function"] == "sql_expression"
    assert av["arguments"]["expression"] == "`bats` IS NULL OR `bats` IN ('L','R','B')"
    rg = A.translate_rule(rule("range", "h", "60 AND 84"))["checks"][0]["check"]["arguments"]["expression"]
    assert rg == "`h` IS NULL OR `h` BETWEEN 60 AND 84"
    cu = A.translate_rule(rule("custom", "h,ab", "h <= ab"))["checks"][0]["check"]["arguments"]
    assert cu["expression"] == "coalesce((h <= ab), TRUE)"
    assert cu["columns"] == ["h", "ab"]


def test_the_rule_description_becomes_the_reason_text_dqx_reports():
    c = A.translate_rule(rule("range", "h", "1 AND 2", description="Height must be plausible"))["checks"][0]
    assert c["check"]["arguments"]["msg"] == "Height must be plausible"


def test_referential_and_strict_uniqueness_use_the_native_dqx_checks():
    fk = A.translate_rule(rule("referential", "team_id", "silver.fbl_team.team_id"))["checks"][0]["check"]
    assert fk == {"function": "foreign_key", "arguments": {"columns": ["team_id"], "ref_columns": ["team_id"], "ref_table": "silver.fbl_team"}}
    u = A.translate_rule(rule("unique_strict", "a,b"))["checks"][0]["check"]
    assert u == {"function": "is_unique", "arguments": {"columns": ["a", "b"], "nulls_distinct": True}}


@pytest.mark.parametrize("action, crit", [("quarantine", "error"), ("fail", "error"), ("warn", "warn")])
def test_actions_map_to_dqx_criticality(action, crit):
    assert A.translate_rule(rule("custom", "a", "a > 0", action=action))["checks"][0]["criticality"] == crit


def test_every_check_carries_the_identity_of_the_rule_it_came_from():
    c = A.translate_rule(rule("range", "h", "1 AND 2", action="warn", rid="PLR-008"))["checks"][0]
    assert c["user_metadata"] == {"rule_id": "PLR-008", "rule_type": "range", "action": "warn", "layer": "silver", "table": "t", "origin": "dqx-shadow"}


@pytest.mark.parametrize("rule_type", ["unique", "exact_duplicate", "standardized", "sql_audit", "join_check"])
def test_types_that_are_not_row_checks_say_why_they_are_not_translated(rule_type):
    t = A.translate_rule(rule(rule_type, action="warn"))
    assert t["status"] == "unsupported" and t["checks"] == [] and len(t["reason"]) > 20


@pytest.mark.parametrize("action", ["dedupe", "standardize"])
def test_actions_that_change_data_are_never_translated(action):
    t = A.translate_rule(rule("custom", "a", "a > 0", action=action))
    assert t["status"] == "unsupported" and "DQX only flags" in t["reason"]


def test_an_unknown_rule_type_or_action_is_unsupported_not_a_crash():
    assert A.translate_rule(rule("telepathy"))["status"] == "unsupported"
    assert A.translate_rule(rule("custom", "a", "a>0", action="explode"))["status"] == "unsupported"


# --------------------------------------------------------------------------- the real contracts
def _real_rules():
    from lakehouse.contract_store import load_contracts
    sys.path.insert(0, str(PIPELINE))
    return compile_all_rules(load_contracts(str(PIPELINE / "contracts")))


def test_every_rule_type_in_our_contracts_is_translated_or_has_a_reason():
    cov = A.coverage(_real_rules())
    unknown = [t for t, why in cov["reasons"].items() if "no translation yet" in why]
    assert not unknown, f"rule types with no translation and no reason: {unknown}: add one to dqx_adapter (translate it, or list it in UNSUPPORTED with a reason)"


def test_the_coverage_of_our_current_contracts_is_pinned():
    """When a contract change moves these numbers the failure is the prompt to look at what the new rule needs, not a bug."""
    cov = A.coverage(_real_rules())
    assert (cov["total"], cov["translated"], cov["unsupported"]) == (150, 113, 37), cov
    unsupported = {t: v["unsupported"] for t, v in cov["by_type"].items() if v["unsupported"]}
    assert unsupported == {"unique": 14, "exact_duplicate": 16, "standardized": 3, "sql_audit": 3, "join_check": 1}


def test_the_adapter_imports_neither_spark_nor_dqx():
    tree = ast.parse((PIPELINE / "src" / "lib" / "dqx_adapter.py").read_text(encoding="utf-8"))
    mods = {n.module if isinstance(n, ast.ImportFrom) else a.name for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom))
            for a in (n.names if isinstance(n, ast.Import) else [None])}
    assert not [m for m in mods if m and (m.startswith("pyspark") or m.startswith("databricks"))], mods


# --------------------------------------------------------------------------- Job wiring
def wiring_problems(job: dict, version: str = A.DQX_VERSION):
    out = []
    tasks = {t["task_key"]: t for t in job["tasks"]}
    envs = {e["environment_key"]: e["spec"] for e in job["environments"]}
    for key in ("dqx", "outbox"):
        t = tasks.get(key)
        if t is None:
            out.append(f"task {key} is missing")
            continue
        if [d["task_key"] for d in t.get("depends_on", [])] != ["pipeline"]:
            out.append(f"{key} must depend on `pipeline` and nothing else")
        if any(d["task_key"] == key for o in job["tasks"] for d in o.get("depends_on", [])):
            out.append(f"something depends on {key}: it must stay report-only")
        if t["spark_python_task"]["parameters"][t["spark_python_task"]["parameters"].index("--code-dir") + 2] != key:
            out.append(f"{key} does not run the tool of the same name")
        if "{{job.run_id}}" not in t["spark_python_task"]["parameters"]:
            out.append(f"{key} must pass --run-id {{{{job.run_id}}}} so its rows tie to the pipeline run")
    if tasks.get("dqx", {}).get("environment_key") != "Dqx":
        out.append("dqx must use its own environment `Dqx`")
    if tasks.get("outbox", {}).get("environment_key") != "Default":
        out.append("outbox needs no DQX: it must use the Default environment")
    for name, spec in envs.items():
        deps = spec.get("dependencies") or []
        if name == "Dqx":
            if deps != [f"databricks-labs-dqx=={version}"]:
                out.append(f"environment Dqx must pin exactly databricks-labs-dqx=={version}, found {deps}")
        elif any("dqx" in d for d in deps):
            out.append(f"environment {name} installs DQX: only `Dqx` may")
    return out


def _job(path, key):
    return yaml.safe_load((PIPELINE / path).read_text(encoding="utf-8"))["resources"]["jobs"][key]


def test_the_real_job_wires_dqx_and_outbox_as_report_only_tasks_with_a_pinned_environment():
    assert wiring_problems(_job("resources/tix_platform.job.yml", "tix_platform")) == []


def test_the_one_off_proof_job_pins_the_same_version_and_requires_dqx():
    job = _job("deploy/dqx_proof.job.yml", "tix_platform_dqx_proof")
    assert [t["task_key"] for t in job["tasks"]] == ["dqx_check", "outbox_check"]
    spec = {e["environment_key"]: e["spec"] for e in job["environments"]}
    assert spec["Dqx"]["dependencies"] == [A.DQX_REQUIREMENT]
    assert "--require-dqx" in job["tasks"][0]["spark_python_task"]["parameters"]
    assert job["tasks"][0]["environment_key"] == "Dqx" and "dependencies" not in spec["Default"]


def _damaged():
    return copy.deepcopy(_job("resources/tix_platform.job.yml", "tix_platform"))


def test_a_dqx_version_mismatch_or_an_unpinned_dependency_is_reported():
    j = _damaged()
    j["environments"][1]["spec"]["dependencies"] = ["databricks-labs-dqx>=0.17"]
    assert any("must pin exactly" in p for p in wiring_problems(j))
    j["environments"][1]["spec"]["dependencies"] = ["databricks-labs-dqx==0.0.1"]
    assert any("must pin exactly" in p for p in wiring_problems(j))


def test_dqx_leaking_into_the_default_environment_is_reported():
    j = _damaged()
    j["environments"][0]["spec"]["dependencies"] = ["databricks-labs-dqx==0.17.2"]
    assert any("only `Dqx` may" in p for p in wiring_problems(j))


def test_a_task_that_depends_on_dqx_or_outbox_is_reported():
    j = _damaged()
    next(t for t in j["tasks"] if t["task_key"] == "readiness")["depends_on"].append({"task_key": "dqx"})
    assert any("report-only" in p for p in wiring_problems(j))


def test_dqx_not_depending_on_the_pipeline_or_using_the_wrong_environment_is_reported():
    j = _damaged()
    t = next(t for t in j["tasks"] if t["task_key"] == "dqx")
    t["depends_on"] = [{"task_key": "tag"}]
    t["environment_key"] = "Default"
    msgs = " ".join(wiring_problems(j))
    assert "depend on `pipeline`" in msgs and "own environment" in msgs


def test_a_missing_run_id_is_reported():
    j = _damaged()
    t = next(t for t in j["tasks"] if t["task_key"] == "outbox")
    t["spark_python_task"]["parameters"].remove("{{job.run_id}}")
    assert any("--run-id" in p for p in wiring_problems(j))


# --------------------------------------------------------------------------- registry and kit
def test_both_tools_are_registered_and_shipped():
    src = (PIPELINE / "run_tool.py").read_text(encoding="utf-8")
    assert re.findall(r'"(dqx|outbox)": \("toolkit\.(dqx_check|reject_outbox)", "main", "argv"\)', src) == [("dqx", "dqx_check"), ("outbox", "reject_outbox")]
    kit = (PIPELINE / "tools" / "build_runner_kit.py").read_text(encoding="utf-8")
    for name in ("dqx_check.py", "reject_outbox.py"):
        assert f'"{name}"' in kit and (PIPELINE / "tools" / name).exists()


def test_the_governance_setup_creates_the_new_tables_and_trend_views():
    g = (PIPELINE / "lakehouse" / "governance.py").read_text(encoding="utf-8")
    for needle in ('"dqx_comparison"', '"dq_outbox_log"', "governance.v_dq_trend", "governance.v_dq_rule_trend", "governance.v_dqx_agreement"):
        assert needle in g, needle
