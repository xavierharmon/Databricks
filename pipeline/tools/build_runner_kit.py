#!/usr/bin/env python3
"""Build lakehouse.zip: the pipeline code in one file.

    python tools/build_runner_kit.py [--out PATH]        (default dist/lakehouse.zip, which is git-ignored)

You rarely run this by hand: tools/sync_to_volume.py calls build_zip() and copies the result to <Volume>/code/lakehouse.zip.
What goes in it:
  lakehouse/*          the runner package (runner, plan, stages, governance)
  lib/*                src/lib modules (contracts, dq_engine, policy, comments, ...) imported as `lib.<name>`
  toolkit/*            the helper tools that run_tool.py starts as Job tasks (generate, stage, verify, governance, ...)
Why a zip for the code: one file to copy, and a zip on sys.path imports fine. It is also the shape of a versioned artifact.
"""
import argparse
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def build_zip(dest: Path):
    dest.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as z:
        for pkg, src in (("lakehouse", ROOT / "lakehouse"),):
            for f in sorted(src.rglob("*.py")):
                z.write(f, f"{pkg}/{f.relative_to(src)}")
        z.writestr("toolkit/__init__.py", "")
        for name in ("generate_tix_data.py", "check_tix_data.py", "identity_reference.py", "catalog_tool.py", "stage_landing.py", "drip_landing.py", "train_models.py", "run_tests.py", "verify_run.py", "probe_workspace.py", "governance_sql.py", "ontology_readiness.py", "dqx_check.py", "reject_outbox.py"):
            z.write(ROOT / "tools" / name, f"toolkit/{name}")      # the helper tools, runnable as Job tasks through run_tool.py
        for f in sorted((ROOT / "src" / "lib").glob("*.py")):          # every other module in lib: a new helper needs no list edit
            z.write(f, f"lib/{f.name}")


def main():
    ap = argparse.ArgumentParser(description="Build the code zip that run_pipeline.py and run_tool.py put on sys.path.")
    ap.add_argument("--out", default=str(ROOT / "dist" / "lakehouse.zip"))
    a = ap.parse_args()
    build_zip(Path(a.out))
    print(f"built {a.out}")


if __name__ == "__main__":
    main()
