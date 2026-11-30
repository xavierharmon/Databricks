"""Tier A: the checkout is complete, the sync ships what the Jobs need, and the zip holds every module.

These guard against the accidents that look like "the pipeline is broken" and cost a debugging session each: deleted stage files, a sync.yml that
stopped shipping a folder, and a lakehouse.zip missing a module that run_tool.py asks for. See lib/integrity.py.
"""
import shutil

import pytest

from lib import integrity as I

SOURCE_ONLY = "needs the source tree (lakehouse/ is not synced to the Volume: it lives inside lakehouse.zip)"


def source_tree(root):
    if not (root / "lakehouse" / "stages").is_dir():
        pytest.skip(SOURCE_ONLY)


def errors(problems):
    return [p for p in problems if p[0] == "error"]


def test_the_checkout_has_every_stage_and_the_sync_ships_what_it_must(pipeline_root):
    source_tree(pipeline_root)
    import yaml
    cfg_path = pipeline_root / "deploy" / "sync.yml"
    cfg = yaml.safe_load(cfg_path.read_text()) if cfg_path.exists() else None
    assert errors(I.repo_problems(pipeline_root, cfg)) == []


def test_the_zip_contains_every_module_the_code_can_ask_for(pipeline_root, tmp_path):
    source_tree(pipeline_root)
    pytest.importorskip("build_runner_kit", reason="tools/ is not present")
    from build_runner_kit import build_zip
    build_zip(tmp_path / "lakehouse.zip")
    assert errors(I.zip_problems(tmp_path / "lakehouse.zip", pipeline_root)) == []


# ---- the guards themselves must be able to fail (each case reproduces a real accident) --------------------------------------------
@pytest.fixture
def copy(pipeline_root, tmp_path):
    source_tree(pipeline_root)
    dest = tmp_path / "pipeline"
    shutil.copytree(pipeline_root / "lakehouse", dest / "lakehouse", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(pipeline_root / "src", dest / "src", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy(pipeline_root / "run_tool.py", dest / "run_tool.py")
    return dest


def test_a_deleted_stage_file_is_reported(copy):
    (copy / "lakehouse" / "stages" / "bronze.py").unlink()
    assert any("bronze.py" in p[1] and "missing" in p[2] for p in errors(I.stage_problems(copy)))


def test_an_emptied_stage_file_is_reported(copy):
    (copy / "lakehouse" / "stages" / "silver.py").write_text("")
    assert any("silver.py" in p[1] and "empty" in p[2] for p in errors(I.stage_problems(copy)))


def test_a_stage_that_lost_the_function_the_runner_calls_is_reported(copy):
    (copy / "lakehouse" / "stages" / "semantic.py").write_text("def something_else():\n    pass\n")
    assert any("semantic.run" in p[2] for p in errors(I.stage_problems(copy)))


def test_a_missing_package_marker_is_reported(copy):
    (copy / "lakehouse" / "stages" / "__init__.py").unlink()
    assert any("__init__" in p[1] for p in errors(I.stage_problems(copy)))


def test_a_sync_config_that_stopped_shipping_required_folders_is_reported():
    cfg = {"sync": [{"dst": "contracts"}, {"dst": "catalog"}]}
    problems = I.sync_problems(cfg)
    assert {p[2].split("'")[1] for p in errors(problems)} == {"policy", "tests"}
    assert {p[2].split("'")[1] for p in problems if p[0] == "warning"} == {"app", "tools", "src", "sql", "data"}


def test_a_zip_missing_a_module_run_tool_asks_for_is_reported(copy, tmp_path):
    import zipfile
    z = tmp_path / "stale.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("toolkit/__init__.py", "")
        for f in (copy / "lakehouse").rglob("*.py"):
            zf.write(f, f.relative_to(copy).as_posix())
    msgs = " | ".join(p[1] for p in errors(I.zip_problems(z, copy)))
    assert "toolkit/run_tests.py" in msgs and "lib/policy.py" in msgs


def test_lib_and_lakehouse_come_from_the_same_artifact():
    """Both from the checkout, or both from lakehouse.zip. A mix (for example `lib` from a stale synced src/ folder and `lakehouse` from a
    newer zip) is how "cannot import name 'test_log' from 'lib'" happened in the workspace."""
    import lakehouse
    import lib
    in_zip = lambda m: ".zip" in str(m.__file__)      # noqa: E731
    assert in_zip(lib) == in_zip(lakehouse), f"mixed versions: lib is {lib.__file__} but lakehouse is {lakehouse.__file__}"
