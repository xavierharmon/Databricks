#!/usr/bin/env python3
"""Data-contract toolbox: lint, stamp, diff (breaking changes), policy-diff, plan, typed-sql.

  python tools/contract_tool.py lint                       # validate every contract in contracts/ (+ metric view definitions)
  python tools/contract_tool.py stamp                      # refresh formula fingerprints (exprHash) after a deliberate change
  python tools/contract_tool.py diff --git-ref origin/main # breaking-change check against another version (CI uses this)
  python tools/contract_tool.py diff --old DIR --new DIR   # same, comparing two folders
  python tools/contract_tool.py --contracts student/contracts plan # print the execution plan the runner would follow
  python tools/contract_tool.py --contracts student/contracts typed-sql team   # print the SELECT silver will run for an entity

Needs PyYAML (pip install pyyaml) on the machine that runs it.
"""
import argparse
import glob
import os
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from lib import contracts as C  # noqa: E402
from lib import policy as P  # noqa: E402


def load(dir_):
    files = sorted(glob.glob(os.path.join(dir_, "**", "*.yaml"), recursive=True))
    return files, [yaml.safe_load(open(f)) for f in files]


def definitions_for(contracts, root):
    defs, parsed = {}, {}
    for c in contracts:
        if C.layer_of(c) == "semantic":
            path = C.cprops(C.main_object(c)).get("definition", "")
            p = Path(root) / path
            if p.exists():
                text = p.read_text()
                defs[os.path.basename(path)] = text
                parsed[path] = C.load_metric_view_definition(text)
    return defs, parsed


def cmd_lint(a):
    files, contracts = load(a.contracts)
    cs = C.ContractSet(contracts)
    defs, parsed = definitions_for(contracts, ROOT)
    findings = C.lint(cs, parsed)
    for sev, cid, msg in findings:
        print(f"{sev.upper():5} {cid}: {msg}")
    pfindings = P.validate(P.load_policy(a.policy, C.parse_yaml), C.compile_all_rules(cs))      # data-quality action overrides
    for sev, ref, msg in pfindings:
        print(f"{sev.upper():5} policy {ref}: {msg}")
    findings = findings + pfindings
    errors = sum(1 for f in findings if f[0] == "error")
    print(f"{len(contracts)} contracts, {errors} errors, {len(findings) - errors} warnings")
    return 1 if errors else 0


def cmd_policy_diff(a):
    """Classify a change to policy/dq_actions.yml. A change that lets more bad data through is BREAKING and needs a MAJOR bump."""
    _, contracts = load(a.contracts)
    rules = C.compile_all_rules(C.ContractSet(contracts))
    new = P.load_policy(a.policy, C.parse_yaml)
    if a.git_ref:
        rel = Path(a.policy).resolve().relative_to(ROOT).as_posix()
        out = subprocess.run(["git", "show", f"{a.git_ref}:{rel}"], cwd=ROOT, capture_output=True, text=True)
        old = P.parse_policy(out.stdout, C.parse_yaml) if out.returncode == 0 else P.empty_policy()
    else:
        old = P.load_policy(a.old, C.parse_yaml) if a.old else P.empty_policy()
    changes, problems = P.classify(old, new, rules)
    print(f"policy {old.get('version')} -> {new.get('version')}")
    for breaking, msg in changes:
        print(f"  {'BREAKING     ' if breaking else 'non-breaking '} {msg}")
    for m in problems:
        print(f"  POLICY ERROR  {m}")
    print("policy version OK" if not problems else f"{len(problems)} problem(s): fix the version or revert the change")
    return 1 if problems else 0


def cmd_stamp(a):
    files, contracts = load(a.contracts)
    n = 0
    for f, c in zip(files, contracts):
        if C.layer_of(c) != "semantic":
            continue
        path = C.cprops(C.main_object(c))["definition"]
        spec = C.load_metric_view_definition((ROOT / path).read_text())
        old = Path(f).read_text()
        new = C.stamp_expr_hashes(old, spec)
        if new != old:
            Path(f).write_text(new)
            n += 1
            print(f"stamped {f}  (now bump `version` and describe the change)")
    print(f"{n} contract(s) updated")
    return 0


def cmd_diff(a):
    if a.git_ref:
        new_files, new = load(a.contracts)
        old = []
        for f in new_files:
            rel = os.path.relpath(f, ROOT)
            out = subprocess.run(["git", "show", f"{a.git_ref}:{rel}"], cwd=ROOT, capture_output=True, text=True)
            if out.returncode == 0:
                old.append(yaml.safe_load(out.stdout))
        # contracts deleted on this branch
        listing = subprocess.run(["git", "ls-tree", "-r", "--name-only", a.git_ref, "contracts/"], cwd=ROOT, capture_output=True, text=True)
        existing = {os.path.relpath(f, ROOT) for f in new_files}
        for rel in listing.stdout.split():
            if rel.endswith(".yaml") and rel not in existing:
                gone = yaml.safe_load(subprocess.run(["git", "show", f"{a.git_ref}:{rel}"], cwd=ROOT, capture_output=True, text=True).stdout)
                old.append(gone)
    else:
        _, old = load(a.old)
        _, new = load(a.new)
    old_by, new_by = {c["id"]: c for c in old}, {c["id"]: c for c in new}
    bad = 0
    for cid in sorted(old_by.keys() - new_by.keys()):
        print(f"BREAKING  {cid}: contract removed")
        bad += 1
    for cid in sorted(new_by.keys() - old_by.keys()):
        print(f"new       {cid} v{new_by[cid]['version']}")
    for cid in sorted(old_by.keys() & new_by.keys()):
        d = C.diff_contracts(old_by[cid], new_by[cid])
        if not (d["breaking"] or d["non_breaking"] or d["policy_errors"]) and C.checksum(old_by[cid]) == C.checksum(new_by[cid]):
            continue
        print(f"{cid}: {old_by[cid]['version']} -> {new_by[cid]['version']}")
        for m in d["breaking"]: print(f"  BREAKING      {m}")
        for m in d["non_breaking"]: print(f"  non-breaking  {m}")
        for m in d["policy_errors"]:
            print(f"  POLICY ERROR  {m}")
            bad += 1
    print("version policy OK" if not bad else f"{bad} problem(s): bump versions (MAJOR for breaking changes) or revert")
    return 1 if bad else 0


def cmd_plan(a):
    sys.path.insert(0, str(ROOT))
    from lakehouse.plan import build_plan, explain
    _, contracts = load(a.contracts)
    cs = C.ContractSet(contracts)
    ordered, deps = build_plan(cs, a.product)
    for i, s in enumerate(ordered, 1):
        d = f" after {', '.join(deps[s.key])}" if deps[s.key] else ""
        print(f"{i:>2}. {s.key:<26}{d}\n      {explain(cs, s, a.product)}")
    return 0


def cmd_typed_sql(a):
    _, contracts = load(a.contracts)
    cs = C.ContractSet(contracts)
    sv, src = cs.entity("silver", a.entity, a.product), cs.entity("source", a.entity, a.product)
    if not sv or not src:
        print(f"need both a silver and a source contract for entity {a.entity!r}")
        return 1
    print(C.typed_select(sv, src))
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--contracts", default=str(ROOT / "contracts"))
    ap.add_argument("--policy", default=str(ROOT / "policy" / "dq_actions.yml"), help="data-quality action overrides")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("lint")
    sub.add_parser("stamp")
    pd_ = sub.add_parser("policy-diff"); pd_.add_argument("--git-ref"); pd_.add_argument("--old")
    d = sub.add_parser("diff"); d.add_argument("--git-ref"); d.add_argument("--old"); d.add_argument("--new")
    pl = sub.add_parser("plan"); pl.add_argument("--product", default="fbl")
    ts = sub.add_parser("typed-sql"); ts.add_argument("entity"); ts.add_argument("--product", default="fbl")
    args = ap.parse_args()
    sys.exit({"lint": cmd_lint, "stamp": cmd_stamp, "diff": cmd_diff, "policy-diff": cmd_policy_diff, "plan": cmd_plan, "typed-sql": cmd_typed_sql}[args.cmd](args))
