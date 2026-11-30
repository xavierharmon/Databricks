"""Is this checkout complete, and does the zip built from it contain everything the code asks for? Pure Python, no Spark.

Why this exists: three different accidents all looked like "the pipeline is broken" and each cost a debugging session.
  * pipeline stage files were deleted from a commit, so the runner could no longer import them;
  * a sync.yml replaced by an older copy silently stopped shipping folders the Jobs depend on;
  * lakehouse.zip was built without a module that run_tool.py asks for (No module named 'toolkit.run_tests').
None of them was caught until a Job failed in the workspace. tools/sync_to_volume.py now runs these checks BEFORE copying anything, and
tests/test_repo_integrity.py runs them on every test run, so the failure shows up on your laptop in seconds.
"""
import ast
import re
import zipfile
from pathlib import Path

REQUIRED_STAGES = ("bronze", "silver", "gold", "semantic", "report")
REQUIRED_SYNC = ("contracts", "policy", "tests")                          # losing one breaks the pipeline or the test gate: an error
EXPECTED_SYNC = ("app", "tools", "src", "sql", "data", "catalog")         # chosen on purpose; losing one is probably an accident: a warning
NOTEBOOK_ROUTE_ONLY = {"fbl_pipeline.py", "sql_runner.py"}                # in src/lib but deliberately not in the zip (build_runner_kit.py)


def _top_level_names(path):
    tree = ast.parse(path.read_text(encoding="utf-8", errors="ignore"))
    names = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            names |= {t.id for t in node.targets if isinstance(t, ast.Name)}
    return names


def stage_problems(root):
    """The runner calls bronze.run, silver.run, gold.build, gold.publish, semantic.run, report.run: each must exist and be defined."""
    root, out = Path(root), []
    stages = root / "lakehouse" / "stages"
    if not (stages / "__init__.py").exists():
        out.append(("error", "lakehouse/stages/__init__.py", "missing"))
    needed = {}
    runner = root / "lakehouse" / "runner.py"
    if runner.exists():
        for mod, attr in re.findall(r"\b(" + "|".join(REQUIRED_STAGES) + r")\.(\w+)\(", runner.read_text(encoding="utf-8", errors="ignore")):
            needed.setdefault(mod, set()).add(attr)
    for name in REQUIRED_STAGES:
        f = stages / f"{name}.py"
        if not f.exists():
            out.append(("error", f"lakehouse/stages/{name}.py", "missing: the runner imports it, so every run would fail"))
        elif f.stat().st_size == 0:
            out.append(("error", f"lakehouse/stages/{name}.py", "empty file"))
        else:
            try:
                defined = _top_level_names(f)
            except SyntaxError as e:
                out.append(("error", f"lakehouse/stages/{name}.py", f"does not parse: {e.msg} (line {e.lineno})"))
                continue
            for attr in sorted(needed.get(name, set()) - defined):
                out.append(("error", f"lakehouse/stages/{name}.py", f"the runner calls {name}.{attr}() but it is not defined"))
    return out


def sync_problems(cfg):
    """`cfg` is the parsed deploy/sync.yml. Required entries missing = error; entries you chose before and lost = warning."""
    dsts = {str(e.get("dst", "")).split("/")[0] for e in (cfg or {}).get("sync", [])}
    out = [("error", "deploy/sync.yml", f"no entry ships '{d}': the Volume would stop receiving it") for d in REQUIRED_SYNC if d not in dsts]
    out += [("warning", "deploy/sync.yml", f"no entry ships '{d}' (it did before). If that is deliberate, remove it from EXPECTED_SYNC in lib/integrity.py")
            for d in EXPECTED_SYNC if d not in dsts]
    return out


def repo_problems(root, cfg=None):
    return stage_problems(root) + (sync_problems(cfg) if cfg is not None else [])


def zip_problems(zip_path, root):
    """Everything on disk that the runner or run_tool.py can ask the zip for must be in it."""
    root, out = Path(root), []
    names = set(zipfile.ZipFile(zip_path).namelist())
    for f in sorted((root / "lakehouse").rglob("*.py")):
        rel = f.relative_to(root).as_posix()
        if "__pycache__" not in rel and rel not in names:
            out.append(("error", rel, "is not in lakehouse.zip"))
    for f in sorted((root / "src" / "lib").glob("*.py")):
        if f.name not in NOTEBOOK_ROUTE_ONLY and f"lib/{f.name}" not in names:
            out.append(("error", f"src/lib/{f.name}", f"is not in lakehouse.zip (it would import as lib.{f.stem})"))
    launcher = root / "run_tool.py"
    if launcher.exists():
        for mod in sorted(set(re.findall(r"toolkit\.(\w+)", launcher.read_text(encoding="utf-8", errors="ignore")))):
            if f"toolkit/{mod}.py" not in names:
                out.append(("error", f"toolkit/{mod}.py", "run_tool.py asks for it but it is not in lakehouse.zip"))
    return out
