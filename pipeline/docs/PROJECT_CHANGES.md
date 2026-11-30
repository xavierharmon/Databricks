# Project change log (newest first)

**How updates are delivered.** Every update arrives as ONE zip of the whole repository (everything except `.git`), named `Databricks_N.zip`,
plus an entry in this file. You never apply single files. To apply an update:

```powershell
cd C:\Users\harmonx\Databricks\Databricks          # your repo root: the folder that holds pipeline\
git status                                           # note anything uncommitted before you start
Expand-Archive C:\path\to\Databricks_N.zip -DestinationPath C:\Users\harmonx\Databricks -Force
git status --short | Select-String '^\?\?|^ ?D'      # NEW and DELETED files only: the ones that matter most (see the note on line endings below)
cd pipeline
py -m pytest -m "not spark"                          # the newest entry below says how many tests to expect
py tools\sync_to_volume.py --dry-run                 # must not print STOPPED
cd ..
git add pipeline; git commit -m "<what this update did>"; git push origin main
```
`.git` is never in the zip, so your history and branches are untouched. Extracting adds and overwrites files; it deletes nothing.
At the start of each working session attach your latest zip: the update is built from YOUR files, not from an old snapshot.

---

## Update 3: 2026-11-30. The tests task failed with `cannot import name 'test_log' from 'lib'`
This zip contains Update 2 as well. Apply this one, not both.

### What you saw
`ImportError: cannot import name 'test_log' from 'lib' (/Volumes/pipeline_mlb_dev/governance/pipeline/src/lib/__init__.py)`, raised while pytest collected six test files, and again in `run_tests.py`.
Good news inside it: the new `run_tests.py` (with `--catalog`, `--min-passed`) is now in your Volume zip, so the earlier stale-zip problem is gone.

### Cause (two things stacked)
1. **The Volume's synced `src/lib/` is stale**: it has no `test_log.py`. The zip is rebuilt from your checkout on every sync, but `src/` is only refreshed if `deploy/sync.yml` has the `src` entry, and the
   sync.yml delivered earlier had lost it (Update 2 restores it). So the zip was new and the `src/` folder old.
2. **My `tests/conftest.py` put `<root>/src` first on the import path**, so the tests imported `lib` from that stale folder while `lakehouse` came from the new zip: a mix of two versions.
   That is a flaw in my test setup, not in your pipeline: the pipeline itself runs only from the zip. Tests in the Volume must test the zip too.

### What changed (5 files)
| File | Change |
|---|---|
| `tests/conftest.py` | Adds `src/` and `tools/` to the import path **only in a repo checkout**. In the Volume the tests use the code inside `lakehouse.zip`, so a stale synced `src/` can no longer shadow it |
| `tools/run_tests.py` | Imports `lib.test_log` **before** pytest runs, so it always resolves from the zip |
| `tests/test_repo_integrity.py` | New test: `lib` and `lakehouse` must come from the same artifact (both from the checkout or both from the zip). Under the old conftest with a stale `src/` it fails with `mixed versions: ...`; with the fix it passes |
| `docs/PROJECT_CHANGES.md`, `docs/RUNBOOK.md` | This entry; the corrected skip count; one troubleshooting row |

### What to expect after applying
- `py -m pytest -m "not spark"`: **53 passed, 1 skipped**.
- Sync, then run the Job: the tests task reports **13 passed, about 19 skipped** and prints `recorded in pipeline_mlb_dev.governance.test_runs: passed`.
  (The skip count dropped from 24 because `test_verify_run.py` now skips as one module instead of six tests; the number to hold is 13 passed.)
- Query it: `SELECT finished_at, outcome, passed, code_version FROM pipeline_mlb_dev.governance.test_runs ORDER BY finished_at DESC` shows one row.
- Optional tidy-up: after the sync, `src/lib/` in the Volume should now contain `test_log.py`, `golden.py` and `integrity.py`. If it does not, the sync is still using a `sync.yml` without the `src` entry.

### Verified, and where
Sandbox (Linux): reproduced your exact error by making a synced `src/lib` stale in a Volume-shaped folder. With the fix, the same stale folder gives **13 passed** through `run_tool.py test --catalog ... --min-passed 13`.
The new test was run both ways (fails on the old conftest, passes on the new one). NOT verified in your workspace: the Job run.

---

## Update 2: 2026-11-30. Repairs found by comparing your repo with what was delivered

### What was wrong (found by diffing your uploaded repo against git history)
1. **Four pipeline stage files were deleted** in commit `d0ec249` (`lakehouse/stages/bronze.py`, `silver.py`, `report.py`, `semantic.py`, and `stages/__init__.py`).
   The runner imports all of them, so every pipeline run would have failed. Nothing in the delivered packages touches them; how they were removed is not
   visible from the repository. They are restored byte-for-byte from your own history (`d0ec249~1`).
2. **`deploy/sync.yml` had been replaced by an older copy** that no longer shipped `app`, `tools`, `src`, `sql` and `data`. That was an earlier delivery's mistake:
   it was built from a snapshot taken before you added those entries. Your pre-delivery version (which already contained the `policy`, `tests` and `pytest.ini` entries) is restored.
3. **The Job's source branch is probably stale.** `origin/main` holds your latest commit; `origin/platform-v3` stops at 2026-11-25 and has none of the new files.
   If the `sync_to_volume` task (or a Databricks Git folder) tracks `platform-v3`, it syncs old code. This is the likeliest reason `lakehouse.zip` in the Volume lacked
   `toolkit/run_tests.py` options and `lib/golden.py`. Open the Job, open the sync task, and check *Source > Branch*: set it to `main`.

### What changed (12 files)
| File | Change |
|---|---|
| `lakehouse/stages/__init__.py`, `bronze.py`, `silver.py`, `report.py`, `semantic.py` | **Restored** from your history |
| `deploy/sync.yml` | **Restored** to your version (adds back `app`, `tools`, `src`, `sql`, `data`) |
| `src/lib/integrity.py` | **New.** Checks that every stage exists and defines what the runner calls, that `sync.yml` still ships the required folders, and that `lakehouse.zip` contains every module on disk and every `toolkit.*` module `run_tool.py` asks for |
| `tools/sync_to_volume.py` | Runs those checks **before copying anything** and again on the built zip. A broken checkout now prints `STOPPED` and copies nothing (not skippable with `--no-lint`) |
| `tests/test_repo_integrity.py` | **New.** 8 Tier A tests; each reproduces one of the accidents above and proves the guard fails on it |
| `tests/helpers.py` | The destructive tests now also refuse to run when the environment says Databricks, in addition to the local-session check |
| `docs/RUNBOOK.md`, `docs/PROJECT_CHANGES.md` | Runbook chapter 0 (how updates are delivered), three troubleshooting rows, the measured test counts; this file is new |

### What to expect after applying
- The new/deleted-files filter above lists exactly 9 new files: the 5 stage files, `integrity.py`, `test_repo_integrity.py`, `PROJECT_CHANGES.md`, and no deleted ones. (`sync.yml`, `sync_to_volume.py`, `helpers.py` and `RUNBOOK.md` show as modified.)
- `py -m pytest -m "not spark"`: **52 passed, 1 skipped** (was 44 and 1; the 8 new tests are the integrity tests).
- `py tools\sync_to_volume.py --dry-run`: `lint ok: 51 contracts`, and no `STOPPED` line.
- After the real sync, the tests task should report **13 passed** (about 19 skipped; see Update 3) with your sync layout. Re-check the Volume zip:
  `zipfile.ZipFile(".../code/lakehouse.zip").namelist()` must contain `toolkit/verify_run.py`, `lib/golden.py`, `lib/test_log.py` and `lakehouse/stages/bronze.py`.

### Verified, and where
- Sandbox (Linux, local Spark 3.5.1): the repaired tree passes the fast tier (52), the real FBL golden-number and write-audit-publish tests (which run bronze, silver and gold, so they prove the
  restored stages work), and the new integrity tests. A real run of `sync_to_volume.py` into a temp folder copied your full layout; the same run on a tree missing `bronze.py`, and on a
  `sync.yml` missing the `policy` entry, each stopped with nothing copied. Running the tests task through `run_tool.py` against that synced folder with Databricks-style skipping gave **13 passed** (24 skipped at that point).
- NOT verified in your workspace: the Job run itself. The branch question in item 3 above is a hypothesis until you read the sync task's source.

---

## Update 1: 2026-11-27 and earlier (already in your repo)
Quality-action policy layer (`policy/dq_actions.yml`, `--env`); `publish()` refuses a gold run whose audit failed; check families and the `v_check_results` view; `governance.test_runs`;
`tools/run_tests.py` with `--min-passed`, `--catalog`, `--run-id`; golden numbers (`tests/golden/golden.json`) and the audit inventory; bypass-attempt tests; `tools/verify_run.py`;
`--require-tested`; tix golden tests; the consolidated `docs/RUNBOOK.md`.

---

## Note: your `git status` is noisy, and that hides real problems
Before this update your repo already showed about **210 modified files**. Almost all of them are the same file with Windows line endings (CRLF) against the repository's (LF): `git diff --ignore-space-at-eol --stat`
shows the real content changes only. With that much noise, a deletion looks like one more line in a long list, which is how the four stage files could go unnoticed. Suggested fix (your decision, because it
rewrites how git sees every file): add a `.gitattributes` containing `* text=auto`, or run `git config core.autocrlf true`, then `git status` should list only real changes. Until then, always use the
new/deleted-files filter shown in the apply steps.
