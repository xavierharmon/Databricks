"""Ontology readiness: a REPORT of whether what Genie Ontology reads is in place. It never fails a task (it always returns 0).

    run_tool.py --code-dir <.../code> readiness --pipeline-root /Volumes/pipeline_mlb_dev/governance/pipeline [--product fbl,tix]
    run_tool.py --code-dir <.../code> readiness --pipeline-root ... --catalog pipeline_mlb_dev --live      # also read Unity Catalog

Why: Ontology is a context layer. It learns from what already exists: comments, metric views, tags, certification, domains and Pages. If those are thin,
Genie answers from thin context, and nothing errors. This report says, per input, what is in place and what is missing, so you can close the gaps first.

Two modes:
  * static (default, no Spark): reads the repository or the synced Volume: contracts, metric view SQL, the catalog YAML and the Job file.
    "Is what we WOULD write complete?" This part runs in the sandbox and in Tier A tests.
  * --live (needs Spark and --catalog): also reads Unity Catalog's information_schema. "Is what we wrote actually THERE?"
    This is the part that answers whether comments and tags survived a publish. It has NOT been run against a real workspace; a query that
    fails is reported as UNKNOWN, never as a pass.

Statuses: OK (in place) | GAP (missing, with a fix) | UNKNOWN (could not be checked here) | INFO (a fact, not a problem).
It reports; it does not gate. Making a GAP fail the Job is a later, separate decision.
"""
import glob
import os
import re
import sys

try:
    from toolkit.governance_sql import is_placeholder, PRODUCTS      # inside run_tool.py / the zip
except ImportError:                                                   # a Git checkout or a test that loads this file by path
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from governance_sql import is_placeholder, PRODUCTS               # noqa: E402

from lib.contracts import main_object, load_metric_view_definition   # noqa: E402

OK, GAP, UNKNOWN, INFO = "OK", "GAP", "UNKNOWN", "INFO"
CERT_TAG = "system.certification_status"
SHOW = 5          # names listed per finding


def F(area, check, status, detail, fix=""):
    return {"area": area, "check": check, "status": status, "detail": detail, "fix": fix}


def _names(items, n=SHOW):
    items = list(items)
    return ", ".join(items[:n]) + (f" and {len(items) - n} more" if len(items) > n else "")


# ------------------------------------------------------------------------------------------------ loading (each can fail on its own)
def find_definitions(root):
    """{file stem: sql text} for the metric view SQL: the flat `definitions` folder on the Volume, or sql/**/metric_views in a checkout."""
    files = glob.glob(os.path.join(root, "definitions", "*.sql")) + glob.glob(os.path.join(root, "sql", "**", "metric_views", "*.sql"), recursive=True)
    out = {}
    for f in sorted(files):
        with open(f, encoding="utf-8") as fh:
            out[os.path.splitext(os.path.basename(f))[0]] = fh.read()
    return out


def load_job_tasks(root):
    path = os.path.join(root, "resources", "tix_platform.job.yml")
    if not os.path.exists(path):
        return None
    import yaml
    with open(path, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    return {t["task_key"]: t for t in doc["resources"]["jobs"]["tix_platform"]["tasks"]}


# ------------------------------------------------------------------------------------------------ static checks
def check_descriptions(contracts, products):
    out = []
    tables, no_purpose, cols, weak = 0, [], 0, []
    for p in products:
        for c in contracts.layer("gold", p):
            obj = main_object(c)
            tables += 1
            purpose = (c.get("description") or {}).get("purpose") or obj.get("description")
            if not str(purpose or "").strip():
                no_purpose.append(obj["physicalName"])
            for pr in obj.get("properties", []):
                cols += 1
                if is_placeholder(pr["name"], pr.get("description")):
                    weak.append(f"{obj['physicalName']}.{pr['name']}")
    out.append(F("Descriptions", "gold table purposes", GAP if no_purpose else OK,
                 f"{tables - len(no_purpose)} of {tables} gold tables have a purpose" + (f"; missing: {_names(no_purpose)}" if no_purpose else ""),
                 "Add description.purpose to the contract." if no_purpose else ""))
    out.append(F("Descriptions", "gold column descriptions", GAP if weak else OK,
                 f"{cols - len(weak)} of {cols} gold columns say something more than their name" + (f"; missing: {_names(weak)}" if weak else ""),
                 "tix gold: tools/tix_gold_descriptions.py then python tools/build_tix_contracts.py. fbl gold: the contract file." if weak else ""))
    sem, sweak = 0, []
    for p in products:
        for c in contracts.layer("semantic", p):
            for pr in main_object(c).get("properties", []):
                sem += 1
                if is_placeholder(pr["name"], pr.get("description")):
                    sweak.append(f"{c['id']}.{pr['name']}")
    out.append(F("Descriptions", "semantic contract properties", GAP if sweak else OK,
                 f"{sem - len(sweak)} of {sem} semantic properties have a real description" + (f"; missing: {_names(sweak)}" if sweak else ""),
                 "Write it in the semantic contract." if sweak else ""))
    return out


def check_metric_views(contracts, products, definitions):
    out, missing_def, missing_top, missing_item, items, no_syn, mismatched = [], [], [], [], 0, 0, []
    for p in products:
        for c in contracts.layer("semantic", p):
            obj = main_object(c)
            stem = obj["physicalName"].split(".")[-1]
            if stem not in definitions:
                missing_def.append(stem)
                continue
            try:
                spec = load_metric_view_definition(definitions[stem])
            except Exception as e:  # noqa: BLE001
                missing_def.append(f"{stem} (unreadable: {str(e)[:60]})")
                continue
            if not str(spec.get("comment") or "").strip():
                missing_top.append(stem)
            fields = (spec.get("fields") or spec.get("dimensions") or []) + (spec.get("measures") or [])
            names = {i["name"] for i in fields}
            props = {pr["name"] for pr in obj.get("properties", [])}
            if names != props:
                mismatched.append(f"{stem} (contract-only {sorted(props - names)[:2]}, view-only {sorted(names - props)[:2]})")
            for i in fields:
                items += 1
                for key in ("comment", "display_name"):
                    if not str(i.get(key) or "").strip():
                        missing_item.append(f"{stem}.{i['name']} no {key}")
                if not i.get("synonyms"):
                    no_syn += 1
    out.append(F("Metric views", "definition file for every semantic contract", GAP if missing_def else OK,
                 "every semantic contract has a metric view SQL file" if not missing_def else f"no usable definition for: {_names(missing_def)}",
                 "Add or fix the SQL under sql/<product>/metric_views/ (the Volume copy is flat: definitions/)." if missing_def else ""))
    out.append(F("Metric views", "view comment and per-field comment + display name", GAP if (missing_top or missing_item) else OK,
                 (f"all {items} fields and measures have a comment and a display name, and every view has a top-level comment" if not (missing_top or missing_item)
                  else f"views without a top-level comment: {_names(missing_top) or 'none'}; items missing text: {_names(missing_item) or 'none'}"),
                 "Add comment:/display_name: in the view YAML." if (missing_top or missing_item) else ""))
    out.append(F("Metric views", "contract and view define the same fields", GAP if mismatched else OK,
                 "contract properties match the view's fields and measures" if not mismatched else f"differ: {_names(mismatched)}",
                 "Make the semantic contract and the view YAML list the same names." if mismatched else ""))
    out.append(F("Metric views", "synonyms", INFO, f"{items - no_syn} of {items} fields and measures have synonyms (alternative words people use); not required",
                 ""))
    return out


def _catalog_tool():
    try:
        from toolkit import catalog_tool as ct       # inside run_tool.py / the zip
    except ImportError:
        import catalog_tool as ct                    # a Git checkout: tools/ is on sys.path (see the import at the top)
    return ct


def check_catalog(root, contracts, products):
    out = []
    cdir = os.path.join(root, "catalog")
    if not os.path.isdir(cdir):
        return [F("Domains and Pages", "catalog YAML", UNKNOWN, f"no catalog folder at {cdir}", "Pass --pipeline-root of a repo checkout or the synced Volume.")]
    ct = _catalog_tool()
    cat = ct.load_catalog(cdir)
    cons = {c["id"]: c for c in contracts.contracts}
    lint = ct.lint(cat, cons)
    errs = [m for sev, w, m in lint if sev == "error"]
    out.append(F("Domains and Pages", "catalog lint", GAP if errs else OK,
                 f"{len(cat['domains'])} domains, {len(cat['pages'])} pages, {len(cat['products'])} products; {len(errs)} lint errors" + (f": {_names(errs)}" if errs else ""),
                 "python tools/catalog_tool.py lint" if errs else ""))
    unresolved = [o["contractId"] for p in cat["products"] for a in p["artifacts"] for v in a["versions"] for o in v.get("out", []) if o["contractId"] not in cons]
    out.append(F("Domains and Pages", "every product output has a contract", GAP if unresolved else OK,
                 "all product outputs resolve to a contract" if not unresolved else f"no contract for: {_names(unresolved)}",
                 "Fix the contractId in catalog/products/*.yml." if unresolved else ""))
    draft = [p.get("title") or p.get("id") for p in cat["pages"] if p.get("state", "draft") != "published"]
    covered = {o["contractId"] for p in cat["products"] for a in p["artifacts"] for v in a["versions"] for o in v.get("out", [])}
    orphans = [main_object(c)["physicalName"] for p in products for layer in ("gold", "semantic") for c in contracts.layer(layer, p) if c["id"] not in covered]
    out.append(F("Domains and Pages", "every gold table and metric view belongs to a data product", GAP if orphans else OK,
                 "every gold table and metric view is an output of a product" if not orphans else
                 f"{len(orphans)} are in no product, so they get no domain and no data_product tag: {_names(orphans)}",
                 "Add each to a product's `out` list in catalog/products/*.yml (or decide it is deliberately outside every product)." if orphans else ""))
    out.append(F("Domains and Pages", "pages", INFO, f"{len(cat['pages']) - len(draft)} published, {len(draft)} draft. Only published Pages reach all Genie One chats; creating them in Databricks is a Beta API not yet run here"))
    out.append(F("Domains and Pages", "Domains / Pages in YOUR workspace", UNKNOWN,
                 "whether Free Edition offers Domains, Pages and Ontology is unconfirmed", "Open Discover and Genie One in the workspace and look (see the test steps)."))
    return out


def check_comment_owner(root, contracts, products):
    ct = _catalog_tool()
    out = []
    cdir = os.path.join(root, "catalog")
    if os.path.isdir(cdir):
        sql = ct.tags_sql(ct.load_catalog(cdir), {c["id"]: c for c in contracts.contracts}, "cat")
        bad = [l for l in sql.splitlines() if l.strip().upper().startswith("COMMENT ON")]
        out.append(F("Single comment owner", "tags-apply writes no comment", GAP if bad else OK,
                     "tags-apply emits tags only" if not bad else f"{len(bad)} COMMENT statements still come from tags-apply",
                     "Comments belong to `governance`." if bad else ""))
    tasks = load_job_tasks(root)
    if tasks is None:
        out.append(F("Single comment owner", "Job runs governance after tag", UNKNOWN, "resources/tix_platform.job.yml is not in this folder (it is not synced to the Volume)", "Run this from the repo checkout to check the Job."))
        return out
    g = tasks.get("governance")
    ok = bool(g) and "tag" in [d["task_key"] for d in g.get("depends_on", [])] and "--apply" in g["spark_python_task"].get("parameters", [])
    out.append(F("Single comment owner", "Job runs governance after tag", OK if ok else GAP,
                 "governance runs with --apply after tag" if ok else "the Job has no governance task that applies and follows tag",
                 "" if ok else "Add the governance task (see docs/RUNBOOK.md 10b)."))
    cert = [k for k, t in tasks.items() if "--certify" in t["spark_python_task"].get("parameters", [])]
    out.append(F("Certification", "Job certifies tables", INFO if not cert else OK,
                 "no certify task in the Job yet: nothing is marked certified by the Job" if not cert else f"certify task(s): {', '.join(cert)}"))
    return out


# ------------------------------------------------------------------------------------------------ live checks (NOT run against a real workspace)
def _expected(contracts, products, catalog):
    """[(schema, table, kind, {column: has_real_description}, contract id)] for every gold table and semantic view of the products."""
    out = []
    for p in products:
        for layer, kind in (("gold", "table"), ("semantic", "view")):
            for c in contracts.layer(layer, p):
                obj = main_object(c)
                schema, table = obj["physicalName"].split(".", 1)
                out.append((schema, table, kind, {pr["name"]: not is_placeholder(pr["name"], pr.get("description")) for pr in obj.get("properties", [])}, c["id"]))
    return out


def check_live(spark, catalog, contracts, products, product_outputs=None):
    """product_outputs: contract ids that are outputs of a data product (from catalog/products). Only those are expected to carry the tags;
    a table in no product is reported by the static check "belongs to a data product", not here. None = expect tags on everything."""
    area = "Unity Catalog (live)"
    exp = _expected(contracts, products, catalog)
    out = []

    def q(sql):
        return spark.sql(sql).collect()

    try:
        tables = {(r.table_schema, r.table_name): (r.comment or "") for r in q(f"SELECT table_schema, table_name, comment FROM {catalog}.information_schema.tables")}
        missing = [f"{s}.{t}" for s, t, _, _, _ in exp if (s, t) not in tables]
        nocomment = [f"{s}.{t}" for s, t, _, _, _ in exp if (s, t) in tables and not tables[(s, t)].strip()]
        out.append(F(area, "expected tables and views exist", GAP if missing else OK,
                     f"{len(exp) - len(missing)} of {len(exp)} exist" + (f"; missing: {_names(missing)}" if missing else ""), "Run the pipeline (publish and semantic stages)." if missing else ""))
        out.append(F(area, "table and view comments present", GAP if nocomment else OK,
                     f"{len(exp) - len(missing) - len(nocomment)} of {len(exp) - len(missing)} have a comment" + (f"; empty: {_names(nocomment)}" if nocomment else ""),
                     "Run the governance task. If it was run and they are empty again, the publish overwrite drops comments (probe line)." if nocomment else ""))
    except Exception as e:  # noqa: BLE001
        out.append(F(area, "table and view comments", UNKNOWN, f"could not read information_schema.tables: {' '.join(str(e).split())[:120]}"))
    try:
        cols = {}
        for r in q(f"SELECT table_schema, table_name, column_name, comment FROM {catalog}.information_schema.columns WHERE table_schema IN ('gold', 'semantic')"):
            cols[(r.table_schema, r.table_name, r.column_name)] = bool((r.comment or "").strip())
        want = [(s, t, c) for s, t, _, d, _ in exp for c, real in d.items() if real]
        lacking = [f"{s}.{t}.{c}" for s, t, c in want if not cols.get((s, t, c), False)]
        out.append(F(area, "column comments present", GAP if lacking else OK,
                     f"{len(want) - len(lacking)} of {len(want)} described columns have a comment in Unity Catalog" + (f"; missing: {_names(lacking)}" if lacking else ""),
                     "Run the governance task; if still missing after it, comments do not survive something that runs later." if lacking else ""))
    except Exception as e:  # noqa: BLE001
        out.append(F(area, "column comments", UNKNOWN, f"could not read information_schema.columns: {' '.join(str(e).split())[:120]}"))
    try:
        tags = {}
        for r in q(f"SELECT schema_name, table_name, tag_name FROM {catalog}.information_schema.table_tags"):
            tags.setdefault((r.schema_name, r.table_name), set()).add(r.tag_name)
        tagged_exp = [(s, t) for s, t, _, _, cid in exp if product_outputs is None or cid in product_outputs]
        untagged = [f"{s}.{t}" for s, t in tagged_exp if "data_product" not in tags.get((s, t), set())]
        views = {t for s, t, k, _, _ in exp if k == "view"}
        lost_views = [u for u in untagged if u.split(".")[1] in views]
        out.append(F(area, "data_product tag present", GAP if untagged else OK,
                     f"{len(tagged_exp) - len(untagged)} of {len(tagged_exp)} product outputs carry the data_product tag" + (f"; missing: {_names(untagged)}" if untagged else ""),
                     ("Run the tag task. Metric views are re-created (CREATE OR REPLACE) on every pipeline run, which drops their tags, so `tag` must run after every pipeline run."
                      if lost_views else "Run the tag task. Missing after it ran: a tag syntax or permission problem.") if untagged else ""))
        cert = [f"{s}.{t}" for s, t, _, _, _ in exp if CERT_TAG in tags.get((s, t), set())]
        out.append(F(area, "certified", INFO, f"{len(cert)} of {len(exp)} carry {CERT_TAG}. The tag name as stored is unverified"))
    except Exception as e:  # noqa: BLE001
        out.append(F(area, "tags", UNKNOWN, f"could not read information_schema.table_tags: {' '.join(str(e).split())[:120]}"))
    return out


# ------------------------------------------------------------------------------------------------ report
def run_checks(root, products, spark=None, catalog=None, live=False):
    """Every check runs on its own: one crashing becomes an UNKNOWN row, never a failure of the report."""
    from lakehouse.contract_store import load_contracts
    findings = []
    try:
        contracts = load_contracts(os.path.join(root, "contracts"))
    except Exception as e:  # noqa: BLE001
        return [F("Setup", "contracts", UNKNOWN, f"could not load contracts from {root}/contracts: {str(e)[:140]}", "Pass --pipeline-root.")]
    try:
        definitions = find_definitions(root)
    except Exception as e:  # noqa: BLE001
        definitions = {}
        findings.append(F("Metric views", "reading definition files", UNKNOWN, str(e)[:140]))
    steps = [("Descriptions", lambda: check_descriptions(contracts, products)),
             ("Metric views", lambda: check_metric_views(contracts, products, definitions)),
             ("Domains and Pages", lambda: check_catalog(root, contracts, products)),
             ("Single comment owner", lambda: check_comment_owner(root, contracts, products))]
    outputs = None
    try:
        ct = _catalog_tool()
        cat = ct.load_catalog(os.path.join(root, "catalog"))
        outputs = {o["contractId"] for p in cat["products"] for a in p["artifacts"] for v in a["versions"] for o in v.get("out", [])}
    except Exception:  # noqa: BLE001: without the catalog every table is expected to carry the tags
        outputs = None
    if live:
        steps.append(("Unity Catalog (live)", (lambda: check_live(spark, catalog, contracts, products, outputs)) if spark is not None and catalog
                      else (lambda: [F("Unity Catalog (live)", "live checks", UNKNOWN, "--live needs --catalog and a Spark session", "Run inside Databricks with --catalog.")])))
    for name, fn in steps:
        try:
            findings += fn()
        except Exception as e:  # noqa: BLE001
            findings.append(F(name, "check crashed", UNKNOWN, f"{type(e).__name__}: {' '.join(str(e).split())[:140]}"))
    if not live:
        findings.append(F("Unity Catalog (live)", "live checks", INFO, "not run. Add --live --catalog <catalog> inside Databricks to check what is actually in Unity Catalog"))
    return findings


def render(findings, root, products, live):
    w = max(len(f["area"]) for f in findings)
    lines = ["ONTOLOGY READINESS  (report only: this never fails a task)",
             f"folder: {root}   products: {','.join(products)}   mode: {'static + live' if live else 'static (no Unity Catalog read)'}", ""]
    for f in findings:
        lines.append(f"{f['status']:<7} {f['area']:<{w}}  {f['check']}: {f['detail']}")
    counts = {s: sum(1 for f in findings if f["status"] == s) for s in (OK, GAP, UNKNOWN, INFO)}
    lines += ["", f"READINESS ok={counts[OK]} gap={counts[GAP]} unknown={counts[UNKNOWN]} info={counts[INFO]} (exit code is always 0)"]
    gaps = [f for f in findings if f["status"] == GAP]
    if gaps:
        lines += ["", "TO CLOSE (in this order):"] + [f"  {i}. {f['area']} / {f['check']} -> {f['fix'] or f['detail']}" for i, f in enumerate(gaps, 1)]
    unk = [f for f in findings if f["status"] == UNKNOWN]
    if unk:
        lines += ["", "ONLY YOUR WORKSPACE CAN ANSWER:"] + [f"  - {f['area']} / {f['check']}: {f['fix'] or f['detail']}" for f in unk]
    return "\n".join(lines)


def _take(argv, name, flag=False):
    for i, a in enumerate(argv):
        if a == name:
            if flag:
                del argv[i]
                return True
            if i + 1 < len(argv):
                v = argv[i + 1]
                del argv[i:i + 2]
                return v
        if not flag and a.startswith(name + "="):
            del argv[i]
            return a.split("=", 1)[1]
    return False if flag else None


def main(argv, log=print, spark=None):
    """Always returns 0."""
    argv = list(argv)
    try:
        root, catalog, live = _take(argv, "--pipeline-root"), _take(argv, "--catalog"), _take(argv, "--live", flag=True)
        products = tuple(p for p in (_take(argv, "--product") or ",".join(PRODUCTS)).split(",") if p)
        if not root:
            here = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
            guess = os.path.dirname(here)
            root = guess if os.path.isdir(os.path.join(guess, "contracts")) else os.getcwd()
        if live and spark is None and catalog:
            try:
                from pyspark.sql import SparkSession
                spark = SparkSession.builder.getOrCreate()
                if catalog != "spark_catalog":
                    spark.sql(f"USE CATALOG {catalog}")
            except Exception as e:  # noqa: BLE001
                log(f"note: no Spark session ({str(e)[:80]}); live checks will say UNKNOWN")
                spark = None
        findings = run_checks(root, products, spark, catalog, live)
        log(render(findings, root, products, live))
    except Exception as e:  # noqa: BLE001: a report must not take a Job down
        log(f"readiness could not finish: {type(e).__name__}: {e}. (This report never fails a task.)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
