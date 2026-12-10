"""Tier A (no Spark): the four one-off incremental-test Jobs (Update 17) stay consistent with the live Job, the tools and each other.

Why: these Jobs are pasted into Databricks by hand and each experiment takes minutes of Job time on a quota nobody has measured. A wrong tool name, a drip that
writes somewhere the pipeline does not read, a pipeline task that has drifted from the real one (so the experiment would not measure the real pipeline), or a
trigger that was left UNPAUSED should fail here, not after you waited.
"""
import re
from pathlib import Path

import pytest
import yaml

PIPELINE = Path(__file__).resolve().parent.parent
DEPLOY = PIPELINE / "deploy"
FILES = {"drip": "incremental_drip", "arrival": "incremental_pipeline_arrival", "schedule": "incremental_pipeline_schedule", "full": "incremental_pipeline_full"}
if not (DEPLOY / "incremental_drip.job.yml").exists():
    pytest.skip("deploy/ is not present in this folder", allow_module_level=True)

LAND = "/Volumes/pipeline_mlb_dev/bronze/landing/tix"


def _job(kind):
    path = DEPLOY / f"{FILES[kind]}.job.yml"
    (key, job), = yaml.safe_load(path.read_text())["resources"]["jobs"].items()
    return job


def _tasks(job):
    return {t["task_key"]: t for t in job["tasks"]}


def _live():
    return _tasks(yaml.safe_load((PIPELINE / "resources" / "tix_platform.job.yml").read_text())["resources"]["jobs"]["tix_platform"])


def _args(task, tool=None):
    p = task["spark_python_task"]["parameters"]
    return p[p.index(tool) + 1:] if tool else p


def test_every_task_uses_a_registered_tool_and_dependencies_resolve_without_a_cycle():
    tools = set(re.findall(r'"(\w+)": \("toolkit\.', (PIPELINE / "run_tool.py").read_text()))
    for kind in FILES:
        job = _job(kind)
        keys = [t["task_key"] for t in job["tasks"]]
        assert len(keys) == len(set(keys)), kind
        for t in job["tasks"]:
            assert all(d["task_key"] in keys for d in t.get("depends_on", [])), (kind, t["task_key"])
            p = t["spark_python_task"]["parameters"]
            if t["spark_python_task"]["python_file"].endswith("run_tool.py"):
                assert p[p.index("--code-dir") + 2] in tools, (kind, t["task_key"])
        done = set()
        while len(done) < len(keys):
            ready = [t["task_key"] for t in job["tasks"] if t["task_key"] not in done and all(d["task_key"] in done for d in t.get("depends_on", []))]
            assert ready, f"{kind}: dependency cycle"
            done.update(ready)


def test_every_job_parameter_a_task_uses_is_defined_and_one_catalog_is_used():
    for kind, name in FILES.items():
        text = (DEPLOY / f"{name}.job.yml").read_text()
        defined = {p["name"] for p in _job(kind)["parameters"]}
        assert set(re.findall(r"\{\{job\.parameters\.(\w+)\}\}", text)) <= defined, kind
        assert set(re.findall(r"pipeline_mlb_\w+", text)) == {"pipeline_mlb_dev"}, kind


def test_the_pipeline_and_verify_tasks_are_the_real_ones():
    live = _live()
    for kind in ("arrival", "schedule", "full"):
        mine = _tasks(_job(kind))
        assert mine["pipeline"]["spark_python_task"] == live["pipeline"]["spark_python_task"], "the experiment must measure the REAL pipeline task"
        assert "depends_on" not in mine["pipeline"], "there is no deliver task here: the drip delivers"
        assert mine["verify"] == live["verify"]
        assert "fixture" not in " ".join(_args(mine["verify"])), "in-run verify stays generic (decided): the golden check is a manual step after batch 6"
        assert not {"generate", "check", "deliver", "sync_to_volume", "lakehouse_tests", "train_model"} & set(mine), kind


def test_the_lean_variants_run_only_pipeline_and_verify_and_the_full_one_adds_exactly_the_four_live_tasks():
    assert set(_tasks(_job("arrival"))) == set(_tasks(_job("schedule"))) == {"pipeline", "verify"}
    live, full = _live(), _tasks(_job("full"))
    assert set(full) == {"pipeline", "verify", "tag", "governance", "certify", "readiness"}
    for k in ("tag", "governance", "certify", "readiness"):
        assert full[k] == live[k], k


def test_triggers_exist_only_where_intended_and_are_created_paused():
    arrival, sched = _job("arrival"), _job("schedule")
    assert arrival["trigger"]["pause_status"] == "PAUSED" and "schedule" not in arrival
    fa = arrival["trigger"]["file_arrival"]
    assert fa["url"].startswith(LAND + "/") and fa["url"].rstrip("/").endswith("_receipts")
    assert sched["schedule"]["pause_status"] == "PAUSED" and "trigger" not in sched
    assert sched["schedule"]["quartz_cron_expression"].split()[1].startswith("0/") and sched["schedule"]["timezone_id"] == "UTC"
    for kind in ("drip", "full"):
        job = _job(kind)
        assert "trigger" not in job and "schedule" not in job, f"{kind} must be started by hand"


def test_overlap_is_queued_not_parallel_and_failures_are_mailed():
    for kind in FILES:
        job = _job(kind)
        assert job["max_concurrent_runs"] == 1 and job["queue"]["enabled"] is True, kind
        assert job["email_notifications"]["on_failure"], kind


def test_the_drip_writes_where_the_pipeline_reads_and_watches_the_folder_the_drip_writes():
    tasks = _tasks(_job("drip"))
    gen = _args(tasks["generate"], "generate")
    out = gen[gen.index("--out") + 1]
    assert gen == ["--out", out, "--seed", "7", "--batches", "6"], "default generator settings only: tests/golden/golden.json applies to them"
    assert out != "/Volumes/pipeline_mlb_dev/bronze/landing/tix_generated" and out.endswith("incr_generated"), "a SEPARATE generated folder"
    assert _args(tasks["check"], "check") == [out]
    stage = _args(tasks["prepare"], "stage")
    assert stage[stage.index("--src") + 1] == out and stage[stage.index("--dst") + 1] == LAND
    assert stage[stage.index("--through") + 1] == "0" and "--reset" in stage
    drip = _args(tasks["drip"], "drip")
    assert drip[drip.index("--src") + 1] == out and drip[drip.index("--dst") + 1] == LAND and drip[drip.index("--first") + 1] == "1"
    assert drip[drip.index("--catalog") + 1] == "pipeline_mlb_dev"
    assert _args(tasks["init_receipts"], "drip") == ["--dst", LAND, "--init"]
    order = [t for t in ("generate", "check", "prepare", "init_receipts", "drip")]
    for a, b in zip(order, order[1:]):
        assert [d["task_key"] for d in tasks[b]["depends_on"]] == [a]
    pipe = _args(_tasks(_job("arrival"))["pipeline"])
    assert pipe[pipe.index("--data-root") + 1] + "/tix" == LAND, "the pipeline reads landing/tix, which is where the drip delivers"


def test_the_drip_defaults_give_the_planned_twelve_minutes_and_the_last_batch_exists():
    d = {p["name"]: p["default"] for p in _job("drip")["parameters"]}
    assert float(d["wait_minutes"]) * int(d["last_batch"]) == 12 and d["test_id"]
    assert int(d["last_batch"]) <= 6, "the generator makes batches 0..6"


def test_the_incremental_jobs_are_one_off_files_not_part_of_the_deployed_bundle():
    assert not list((PIPELINE / "resources").glob("*incremental*")), "these are pasted by hand and deleted again: they must not be deployed with the bundle"
    bundle = (PIPELINE / "databricks.yml").read_text()
    assert "incremental" not in bundle


PLAN = PIPELINE / "docs" / "WORKSPACE_TEST_PLAN.md"


def _phase9():
    text = PLAN.read_text()
    return text[text.index("## Phase 9."):text.index("## Results sheet")]


def test_phase_9_names_every_job_and_every_probe_line_it_tells_you_to_read():
    text = _phase9()
    for kind in FILES:
        assert _job(kind)["name"] in text, f"Phase 9 does not mention {_job(kind)['name']}"
    src = (PIPELINE / "tools" / "probe_workspace.py").read_text()
    names = re.findall(r"`((?:delta|volume|overwrite|system_table)[\w.\[\]]*)`", text)
    assert len(names) >= 7
    for n in names:
        assert n.split("[")[0] in src or n in src, f"Phase 9 tells you to read a probe line that does not exist: {n}"


def test_the_probe_emits_the_manual_trigger_and_schedule_lines_phase_9_refers_to():
    src = (PIPELINE / "tools" / "probe_workspace.py").read_text()
    for name in ("file_arrival_trigger_on_a_volume", "file_arrival_for_replaced_files_and_subfolders", "shortest_schedule", "failure_email_arrives",
                 "catalog_explorer_lineage_tab", "system.access.column_lineage"):
        assert name in src, name


def test_the_lab_and_the_analysis_exist_and_keep_their_results_empty_until_you_paste_them():
    lab = (PIPELINE / "docs" / "DELTA_AND_LINEAGE_LAB.md").read_text()
    assert "NOT run" in lab and "RETAIN 0" in lab and "DRY RUN" in lab
    assert lab.count("Result: _(") >= 7, "the steps nobody has run keep an empty Result cell"
    assert "steps 1 and 2 were run" in lab and "H1 is dead" in lab, "the results that were run are recorded"
    assert "VACUUM pipeline_mlb_dev.zz_lab.ledger RETAIN" not in lab, "the lab must never run VACUUM with a retention override"
    assert all(t not in lab for t in ("gold.tix_dim_event SET", "UPDATE pipeline_mlb_dev.gold", "DELETE FROM pipeline_mlb_dev.gold", "INSERT INTO pipeline_mlb_dev.gold"))
    inc = (PIPELINE / "docs" / "INCREMENTAL_TEST.md").read_text()
    assert "## 3. What we measured" in inc and "EMPTY on purpose" in inc


def _docs():
    return {p.name: p.read_text() for p in (PIPELINE / "docs").glob("*.md")}


def test_sql_in_the_docs_only_names_columns_that_the_logs_really_have():
    """Update 17 shipped a lab query that selected a column (rows_published) that gold_publish_log does not have. Check every doc query against the real DDL."""
    import sys
    sys.path.insert(0, str(PIPELINE / "src"))
    from lib import publish_guard as PG
    ddls = {"gold_publish_log": PG.PUBLISH_LOG_DDL}
    ddls["incremental_test_log"] = __import__("drip_landing").LOG_DDL
    ddls["pipeline_step_log"] = re.search(r'STEP_LOG_DDL = "([^"]+)"', (PIPELINE / "lakehouse" / "governance.py").read_text()).group(1)      # governance.py imports pyspark
    checked = 0
    words = {"select", "distinct", "as", "interval", "minutes", "minute", "case", "when", "then", "else", "end", "run_id"}
    for name, text in _docs().items():
        for block in re.findall(r"```sql\n(.*?)```", text, re.S):
            for m in re.finditer(r"FROM\s+[\w.]*?(gold_publish_log|incremental_test_log|pipeline_step_log)\b", block, re.I):
                head = block[:m.start()]
                select_list = head[head.upper().rfind("SELECT") + 6:]          # the nearest SELECT before this FROM: the columns this query reads
                select_list = re.sub(r"'[^']*'", "", select_list)
                select_list = re.sub(r"\b\w+\.", "", select_list)                 # drop table aliases such as d. and r.
                aliases = set(re.findall(r"\bAS\s+(\w+)", select_list, re.I))
                have = {c.split()[0] for c in ddls[m.group(1)].split(",")}
                tokens = set(re.findall(r"[A-Za-z_]\w*(?!\w|\()", select_list))
                bad = {t for t in tokens if t.lower() not in words and t not in have and t not in aliases and not t.isdigit()}
                assert not bad, f"{name}: a query on {m.group(1)} names columns it does not have: {sorted(bad)}"
                checked += 1
    assert checked >= 5 and "rows_published" not in "".join(_docs().values())


def test_phase_10_runbook_chapter_and_the_corrected_claims_exist():
    docs = _docs()
    plan = docs["WORKSPACE_TEST_PLAN.md"]
    p10 = plan[plan.index("## Phase 10."):plan.index("## Results sheet")]
    assert "information_schema.columns" in p10 and "without_comment" in p10 and "REPAIRED" in p10 and "BEFORE you apply Update 18" in p10
    assert "RESOLVED 2026-12-08, the earlier reading was WRONG" in plan and "the real publish keeps column comments" not in plan
    rb = docs["RUNBOOK.md"]
    assert "## 13. Updates 17 and 18" in rb and "### 13.5" in rb and "chapter 13.5" in rb
