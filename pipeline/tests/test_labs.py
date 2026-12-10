"""Tier A (no Spark): the labs in docs/labs stay out of the pipeline and out of harm's way.

The labs (DQX, Genie Agents, the catch matrix) are hands-on material that is NOT part of the Job. Each test below pins one way they could hurt the real thing:
  * the sync shipped them to the Volume, or pytest collected them as tests;
  * a lab SQL file wrote to a real schema (gold, silver, semantic, governance) instead of the scratch schema zz_lab;
  * a notebook carried a token, called sys.exit, used a dbfs: path, or wrote to a table outside zz_lab;
  * the Genie question set stopped being well formed (a reference SQL that uses MEASURE(), names a table that does not exist, or lost its columns);
  * a notebook or document drifted (a notebook no document mentions, or a document that names a notebook that is gone).
Every check is a function of a folder, so each test also runs it on a damaged COPY and expects a complaint: a guard that cannot fail guards nothing.
Skipped where docs/labs is absent (the synced Volume).
"""
import csv
import re
import shutil
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
if not (PIPELINE / "docs" / "labs").is_dir():
    pytest.skip("no docs/labs: this looks like the synced Volume", allow_module_level=True)

WRITE = re.compile(
    r"^\s*(CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW|SCHEMA)(?:\s+IF\s+NOT\s+EXISTS)?|INSERT\s+INTO|UPDATE|DELETE\s+FROM|"
    r"DROP\s+(?:TABLE|VIEW|SCHEMA)(?:\s+IF\s+EXISTS)?|ALTER\s+TABLE|COMMENT\s+ON\s+(?:TABLE|COLUMN)|MERGE\s+INTO|TRUNCATE\s+TABLE)\s+(\S+)",
    re.I)
PY_WRITE = re.compile(r"saveAsTable\(|\.write\.|INSERT INTO|\bDROP (TABLE|VIEW|SCHEMA)|CREATE (OR REPLACE )?(TABLE|VIEW|SCHEMA)|DELETE FROM|MERGE INTO|TRUNCATE TABLE")
SECRETS = re.compile(r"dapi[0-9a-f]{16,}|eyJ[A-Za-z0-9_\-]{20,}|DATABRICKS_TOKEN\s*=\s*[\"']|Bearer\s+[A-Za-z0-9._\-]{20,}")
KINDS = {"answerable", "edge", "ambiguous", "unanswerable"}
COLUMNS = ["id", "group", "phrasing", "question", "kind", "view", "tier", "split", "gold_sql", "measure_sql", "expected_columns",
           "evaluation_note", "failure_mode", "seed7_result"]


def sql_problems(labs: Path):
    out = []
    files = sorted((labs / "catch_matrix").glob("*.sql"))
    if not files:
        return [("catch_matrix", "no SQL files")]
    for f in files:
        text = f.read_text(encoding="utf-8")
        if not text.startswith("-- Databricks notebook source"):
            out.append((f.name, "does not start with '-- Databricks notebook source'"))
        code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("--"))
        code = re.sub(r"\$\$.*?\$\$", "$$$$", code, flags=re.S)
        for stmt in code.split(";"):
            m = WRITE.match(stmt)
            if m and "zz_lab" not in m.group(2):
                out.append((f.name, f"writes outside zz_lab: {m.group(0).strip()[:80]}"))
    names = {f.name: f.read_text(encoding="utf-8") for f in files}
    if not any("CREATE SCHEMA IF NOT EXISTS pipeline_mlb_dev.zz_lab" in t for t in names.values()):
        out.append(("J0", "nothing creates the scratch schema zz_lab"))
    if not any("DROP SCHEMA IF EXISTS pipeline_mlb_dev.zz_lab CASCADE" in t for t in names.values()):
        out.append(("J9", "nothing drops the scratch schema zz_lab"))
    return out


def py_problems(labs: Path):
    out = []
    files = sorted(labs.rglob("*.py"))
    if not files:
        return [("labs", "no notebooks")]
    for f in files:
        text = f.read_text(encoding="utf-8")
        if not text.startswith("# Databricks notebook source"):
            out.append((f.name, "does not start with '# Databricks notebook source'"))
        if SECRETS.search(text):
            out.append((f.name, "looks like it contains a token"))
        if "sys.exit(" in text:
            out.append((f.name, "calls sys.exit (a Databricks script task treats exit(0) as failure; notebooks must not either)"))
        if "dbfs:" in text:
            out.append((f.name, "uses a dbfs: path (the repo convention is plain /Volumes)"))
        for line in text.splitlines():
            if line.lstrip().startswith("#"):
                continue
            if PY_WRITE.search(line) and "zz_lab" not in line:
                out.append((f.name, f"a write that does not name zz_lab: {line.strip()[:80]}"))
    return out


def gold_tables(contracts: Path):
    names = set()
    for f in contracts.rglob("*.y*ml"):
        d = yaml.safe_load(f.read_text(encoding="utf-8"))
        for s in (d or {}).get("schema", []) or []:
            pn = str(s.get("physicalName", ""))
            if pn.startswith("gold."):
                names.add(pn.split(".", 1)[1])
    return names


def csv_problems(labs: Path, contracts: Path):
    path = labs / "genie" / "questions.csv"
    if not path.exists():
        return [("questions.csv", "missing")]
    rows = list(csv.DictReader(path.open(encoding="utf-8", newline="")))
    out = []
    if not rows or list(rows[0].keys()) != COLUMNS:
        return [("questions.csv", f"columns are {list(rows[0].keys()) if rows else None}, expected {COLUMNS}")]
    gold = gold_tables(contracts)
    ids, groups, texts = set(), {}, set()
    for r in rows:
        i = r["id"]
        if i in ids:
            out.append((i, "duplicate id"))
        ids.add(i)
        if r["question"] in texts:
            out.append((i, "duplicate question text"))
        texts.add(r["question"])
        if i != f"{r['group']}-{r['phrasing']}":
            out.append((i, "id is not group-phrasing"))
        if r["kind"] not in KINDS:
            out.append((i, f"unknown kind {r['kind']}"))
        if r["tier"] not in ("core", "extended"):
            out.append((i, f"unknown tier {r['tier']}"))
        if r["split"] not in ("practice", "exam"):
            out.append((i, f"unknown split {r['split']}"))
        if r["tier"] == "core" and r["split"] == "exam":
            out.append((i, "a core question must not be in the held-out exam set"))
        groups.setdefault(r["group"], []).append(r)
        sql = r["gold_sql"]
        if r["kind"] in ("answerable", "edge"):
            for col in ("gold_sql", "measure_sql", "expected_columns", "seed7_result"):
                if not r[col]:
                    out.append((i, f"{col} is empty"))
            if "MEASURE(" in sql.upper():
                out.append((i, "gold_sql uses MEASURE(): the reference must not read the metric view it tests"))
            if ".semantic." in sql:
                out.append((i, "gold_sql reads the semantic layer"))
            if sql and not sql.lstrip().upper().startswith("SELECT"):
                out.append((i, "gold_sql is not a SELECT"))
            if ";" in sql:
                out.append((i, "gold_sql contains ';'"))
            for t in re.findall(r"\{\{catalog\}\}\.gold\.(\w+)", sql):
                if t not in gold:
                    out.append((i, f"gold_sql names gold.{t}, which no gold contract defines"))
            if sql and "{{catalog}}.gold." not in sql:
                out.append((i, "gold_sql does not read a gold table"))
            if r["measure_sql"] and "MEASURE(" not in r["measure_sql"].upper():
                out.append((i, "measure_sql has no MEASURE()"))
        else:
            if sql or r["measure_sql"]:
                out.append((i, "an ambiguous or unanswerable question must have no SQL (it is judged by its evaluation note)"))
            if not r["evaluation_note"]:
                out.append((i, "no evaluation_note"))
    for g, rs in groups.items():
        if sorted(int(x["phrasing"]) for x in rs) != list(range(1, len(rs) + 1)) or len(rs) < 2:
            out.append((g, "phrasings must be numbered 1..n with at least two"))
        if len({x["gold_sql"] for x in rs}) != 1:
            out.append((g, "phrasings of one group must share one gold_sql"))
        if len({x["split"] for x in rs}) != 1 or len({x["tier"] for x in rs}) != 1:
            out.append((g, "a group must sit entirely in one tier and one split"))
    if not any("glorp" in r["question"].lower() for r in rows):
        out.append(("questions.csv", "the invented-term question (glorp) is missing"))
    return out


def doc_problems(labs: Path):
    out = []
    folders = {"D": labs / "dqx", "G": labs / "genie", "J": labs / "catch_matrix"}
    docs = {n: (labs / n).read_text(encoding="utf-8") for n in ("README.md", "DQX_LAB.md", "GENIE_AGENTS_LAB.md", "CATCH_MATRIX_LAB.md")}
    alltext = "\n".join(docs.values())
    for kind, folder in folders.items():
        for f in sorted(folder.glob("[DGJ][0-9]*")):
            if f.name not in alltext:
                out.append((f.name, "no lab document mentions this notebook"))
    for name in sorted(set(re.findall(r"\b([DGJ]\d+_[A-Za-z0-9_]+\.(?:py|sql))\b", alltext))):
        if not (folders[name[0]] / name).exists():
            out.append((name, "a lab document names this notebook but it does not exist"))
    for f in sorted(list((labs / "dqx").glob("*.py")) + list((labs / "genie").glob("*.py")) + list((labs / "catch_matrix").glob("*.sql"))):
        if f.name.startswith(("D5", "G6", "J0", "J9")):          # reading, API logging, setup and cleanup have nothing to predict
            continue
        if "redict" not in f.read_text(encoding="utf-8"):
            out.append((f.name, "no prediction box"))
    return out


def sync_problems(sync_yml: Path, pytest_ini: Path, labs: Path):
    out = []
    cfg = yaml.safe_load(sync_yml.read_text(encoding="utf-8"))
    for e in cfg.get("sync", []):
        srcs = e["src"] if isinstance(e["src"], list) else [e["src"]]
        for s in srcs:
            s = str(s).strip("/")
            if s == "docs" or s.startswith("docs/") or s == ".":
                out.append(("deploy/sync.yml", f"entry '{e.get('name')}' ships '{s}', which would carry docs/labs to the Volume"))
        d = str(e.get("dst", "")).strip("/")
        if d == "lab" or d.startswith("lab/"):
            out.append(("deploy/sync.yml", f"entry '{e.get('name')}' writes to '{d}', the folder the labs use on the Volume: a prune would delete lab files"))
    if "testpaths = tests" not in pytest_ini.read_text(encoding="utf-8"):
        out.append(("pytest.ini", "testpaths is no longer 'tests'"))
    for f in labs.rglob("test_*.py"):
        out.append((str(f.relative_to(labs)), "a test file inside docs/labs"))
    return out


@pytest.fixture()
def labcopy(tmp_path):
    dst = tmp_path / "labs"
    shutil.copytree(PIPELINE / "docs" / "labs", dst)
    return dst


def test_the_real_labs_pass_every_guard():
    labs = PIPELINE / "docs" / "labs"
    problems = (sql_problems(labs) + py_problems(labs) + csv_problems(labs, PIPELINE / "contracts") + doc_problems(labs)
                + sync_problems(PIPELINE / "deploy" / "sync.yml", PIPELINE / "pytest.ini", labs))
    assert not problems, problems


# ---- break it on purpose: each damaged copy must be reported -------------------------------------------------------------------------

def test_a_sql_write_outside_zz_lab_is_reported(labcopy):
    f = labcopy / "catch_matrix" / "J2_bad_data.sql"
    f.write_text(f.read_text(encoding="utf-8").replace("UPDATE pipeline_mlb_dev.zz_lab.tix_fact_ticket_transfer", "UPDATE pipeline_mlb_dev.gold.tix_fact_ticket_transfer", 1), encoding="utf-8")
    assert any("writes outside zz_lab" in p[1] for p in sql_problems(labcopy))


def test_an_added_drop_of_a_real_table_is_reported(labcopy):
    f = labcopy / "catch_matrix" / "J9_cleanup.sql"
    f.write_text(f.read_text(encoding="utf-8") + "\n-- COMMAND ----------\n\nDROP TABLE pipeline_mlb_dev.gold.tix_dim_event;\n", encoding="utf-8")
    assert any("writes outside zz_lab" in p[1] for p in sql_problems(labcopy))


def test_a_lab_that_no_longer_creates_or_drops_the_scratch_schema_is_reported(labcopy):
    (labcopy / "catch_matrix" / "J9_cleanup.sql").write_text("-- Databricks notebook source\nSELECT 1;\n", encoding="utf-8")
    assert any("drops the scratch schema" in p[1] for p in sql_problems(labcopy))


def test_a_token_in_a_notebook_is_reported(labcopy):
    f = labcopy / "dqx" / "D1_hello_dqx.py"
    fake = "da" + "pi" + "0123456789abcdef0123456789abcdef"            # built at run time: no token-shaped text exists in this file
    f.write_text(f.read_text(encoding="utf-8") + f"\nx = '{fake}'\n", encoding="utf-8")
    assert any("token" in p[1] for p in py_problems(labcopy))


def test_a_notebook_write_outside_zz_lab_is_reported(labcopy):
    f = labcopy / "dqx" / "D7_catch_matrix_dqx.py"
    f.write_text(f.read_text(encoding="utf-8") + '\ndf.write.saveAsTable("pipeline_mlb_dev.gold.tix_dim_event")\n', encoding="utf-8")
    assert any("a write that does not name zz_lab" in p[1] for p in py_problems(labcopy))


def test_sys_exit_and_dbfs_paths_in_a_notebook_are_reported(labcopy):
    f = labcopy / "genie" / "G6_eval_api_and_log.py"
    f.write_text(f.read_text(encoding="utf-8") + "\nimport sys\nsys.exit(0)\nx = 'dbfs:/Volumes/a'\n", encoding="utf-8")
    msgs = " ".join(p[1] for p in py_problems(labcopy))
    assert "sys.exit" in msgs and "dbfs:" in msgs


def _rows(labcopy):
    path = labcopy / "genie" / "questions.csv"
    return path, list(csv.DictReader(path.open(encoding="utf-8", newline="")))


def _write(path, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, quoting=csv.QUOTE_ALL, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def test_a_reference_sql_that_uses_measure_is_reported(labcopy):
    path, rows = _rows(labcopy)
    rows[0]["gold_sql"] = "SELECT MEASURE(total_earnings) FROM {{catalog}}.gold.tix_fact_ticket_transfer"
    _write(path, rows)
    assert any("MEASURE()" in p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))


def test_a_reference_sql_naming_a_missing_gold_table_is_reported(labcopy):
    path, rows = _rows(labcopy)
    rows[0]["gold_sql"] = "SELECT COUNT(*) AS n FROM {{catalog}}.gold.not_a_table"
    _write(path, rows)
    assert any("not_a_table" in p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))


def test_a_missing_reference_sql_or_expected_columns_is_reported(labcopy):
    path, rows = _rows(labcopy)
    r = next(x for x in rows if x["kind"] == "answerable")
    r["gold_sql"] = ""
    r["expected_columns"] = ""
    _write(path, rows)
    msgs = " ".join(p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))
    assert "gold_sql is empty" in msgs and "expected_columns is empty" in msgs


def test_sql_on_an_unanswerable_question_and_a_lost_glorp_question_are_reported(labcopy):
    path, rows = _rows(labcopy)
    for r in rows:
        if r["group"] == "U1":
            r["gold_sql"] = "SELECT 1"
            r["question"] = r["question"].replace("glorp", "blorp")
    _write(path, rows)
    msgs = " ".join(p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))
    assert "must have no SQL" in msgs and "glorp" in msgs


def test_a_core_question_in_the_exam_set_and_a_split_group_are_reported(labcopy):
    path, rows = _rows(labcopy)
    rows[0]["split"] = "exam"
    _write(path, rows)
    msgs = " ".join(p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))
    assert "held-out exam set" in msgs and "one tier and one split" in msgs


def test_an_orphan_notebook_and_a_phantom_notebook_are_reported(labcopy):
    (labcopy / "dqx" / "D8_unlisted.py").write_text("# Databricks notebook source\n# MAGIC %md\n# MAGIC predict\n", encoding="utf-8")
    f = labcopy / "DQX_LAB.md"
    f.write_text(f.read_text(encoding="utf-8") + "\nSee also D9_gone.py.\n", encoding="utf-8")
    msgs = " ".join(p[1] for p in doc_problems(labcopy))
    assert "no lab document mentions" in msgs and "does not exist" in msgs


def test_a_sync_entry_that_ships_the_labs_or_writes_into_the_lab_folder_is_reported(labcopy, tmp_path):
    cfg = yaml.safe_load((PIPELINE / "deploy" / "sync.yml").read_text(encoding="utf-8"))
    cfg["sync"].append({"name": "docs", "src": "docs", "dst": "docs"})
    cfg["sync"].append({"name": "x", "src": "other", "dst": "lab/other"})
    f = tmp_path / "sync.yml"
    f.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    msgs = " ".join(p[1] for p in sync_problems(f, PIPELINE / "pytest.ini", labcopy))
    assert "carry docs/labs" in msgs and "prune would delete" in msgs


def test_a_test_file_inside_the_labs_is_reported(labcopy):
    (labcopy / "dqx" / "test_oops.py").write_text("def test_x():\n    pass\n", encoding="utf-8")
    assert any("a test file inside docs/labs" in p[1] for p in sync_problems(PIPELINE / "deploy" / "sync.yml", PIPELINE / "pytest.ini", labcopy))


def test_a_duplicate_id_and_a_duplicate_question_are_reported(labcopy):
    path, rows = _rows(labcopy)
    rows[1]["id"] = rows[0]["id"]
    rows[3]["question"] = rows[2]["question"]
    _write(path, rows)
    msgs = " ".join(p[1] for p in csv_problems(labcopy, PIPELINE / "contracts"))
    assert "duplicate id" in msgs and "duplicate question text" in msgs
