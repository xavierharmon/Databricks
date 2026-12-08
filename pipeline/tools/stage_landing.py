#!/usr/bin/env python3
"""Copy generated tix batches into the landing folders the pipeline reads.   (runs on a laptop or as a Databricks Job task)

    python run_tool.py stage --src /Volumes/<cat>/bronze/landing/tix_generated --dst /Volumes/<cat>/bronze/landing/tix --through 3

Why a step of its own: the generator writes one folder per BATCH; the pipeline reads one folder per ENTITY. Copying batches 0..N in
order reproduces what real deliveries would have built up: numbered stream files accumulate, snapshot files (customer.csv, event.csv)
are replaced by the later batch. Run it again with a bigger --through to 'deliver' more days. Never copy truth/ or answer_key/.

Update 17: the copy itself lives in deliver_batches(), which tools/drip_landing.py reuses, so a drip delivery and `stage --through K`
use the SAME copy logic. Each file is written under a hidden temporary name (".<name>.tmp") and then renamed to its final name. Spark
ignores names that start with "." or "_", so a pipeline run that starts mid-copy never reads a half-written file. If the volume refuses
the rename, the file is copied straight to its final name and the result says so (atomic_ok = False): a run overlapping such a copy could read a partial file.
"""
import argparse
import os
import re
import shutil
from pathlib import Path


def tmp_name(target):
    return target.parent / f".{target.name}.tmp"


def copy_one(f, target, atomic=True):
    """Copy f to target. Returns (bytes, how) where how is 'rename' (temp name, then rename) or 'direct' (straight to the final name)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    size = Path(f).stat().st_size
    if atomic:
        tmp = tmp_name(target)
        try:
            shutil.copyfile(f, tmp)
            os.replace(tmp, target)
            return size, "rename"
        except OSError:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
    shutil.copyfile(f, target)
    return size, "direct"


def batch_number(folder):
    return int(re.sub(r"\D", "", folder.name))


def deliver_batches(src, dst, batches, atomic=True):
    """Copy the files of the given batch numbers (in order) from <src>/batches/batch_NNN/<entity>/ into <dst>/<entity>/.

    Returns {"copied", "replaced", "bytes", "renamed", "direct"}. `src` is the generator's --out folder."""
    root, dst = Path(src) / "batches", Path(dst)
    if not root.is_dir():
        raise SystemExit(f"no batches folder under {src}: run the generator first")
    wanted = set(batches)
    out = {"copied": 0, "replaced": 0, "bytes": 0, "renamed": 0, "direct": 0}
    for b in sorted(root.glob("batch_*"), key=batch_number):
        if batch_number(b) not in wanted:
            continue
        for ent in sorted(p for p in b.iterdir() if p.is_dir()):
            for f in sorted(ent.iterdir()):
                target = dst / ent.name / f.name
                out["replaced"] += target.exists()
                size, how = copy_one(f, target, atomic)
                out["copied"] += 1
                out["bytes"] += size
                out["renamed" if how == "rename" else "direct"] += 1
    return out


def available_batches(src):
    root = Path(src) / "batches"
    return sorted(batch_number(b) for b in root.glob("batch_*")) if root.is_dir() else []


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", required=True, help="the generator's --out folder (holds batches/)")
    ap.add_argument("--dst", required=True, help="landing folder for the product, e.g. <data-root>/tix")
    ap.add_argument("--through", type=int, default=0, help="deliver batches 0..N")
    ap.add_argument("--reset", action="store_true", help="empty --dst first")
    ap.add_argument("--no-atomic", action="store_true", help="copy straight to the final name (the pre-Update-17 behaviour)")
    a = ap.parse_args(argv)
    if not (Path(a.src) / "batches").is_dir():
        raise SystemExit(f"no batches folder under {a.src}: run the generator first")
    dst = Path(a.dst)
    if a.reset and dst.exists():
        shutil.rmtree(dst)
    r = deliver_batches(a.src, dst, [n for n in available_batches(a.src) if n <= a.through], atomic=not a.no_atomic)
    print(f"delivered batches 0..{a.through}: {r['copied']} files copied ({r['replaced']} replaced snapshots) into {dst}")
    if r["direct"] and not a.no_atomic:
        print(f"  note: {r['direct']} files could not be renamed into place and were copied directly (not atomic on this filesystem)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
