"""Tier A (no Spark): nothing in the repository looks like a token, key or password.

Why this exists: you commit this folder to GitHub, and a credential in a commit is public the moment it is pushed (deleting it later does not help;
it stays in history). `.gitignore` blocks credential FILES, but nothing checked credential TEXT inside ordinary files: a notebook, a test, a doc.
This scans every text file in the checkout for token-shaped strings (Databricks personal access tokens, JWTs, bearer headers, cloud and GitHub keys,
private keys) and for quoted literals assigned to names like token, secret, password or api_key. Reading a value from the environment is fine.

Rules the tests also hold themselves to:
  * the scan NEVER prints a matched value, only file, line and kind, so a failing run cannot leak what it found;
  * this file contains no token-shaped text (the test strings are built at run time), so it does not trip itself;
  * every pattern has a test that plants one (built at run time) in a temporary tree and expects a complaint.
Skipped on the synced Volume (it has no README or bundle: it is not a repo checkout).
"""
import re
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
if not (PIPELINE / "databricks.yml").exists():
    pytest.skip("not a repo checkout (no databricks.yml): this looks like the synced Volume", allow_module_level=True)

# The repository root is the folder you commit (it holds .gitignore and sql/ beside pipeline/): scan all of it, not only pipeline/.
ROOT = PIPELINE.parent if (PIPELINE.parent / ".gitignore").exists() else PIPELINE

PATTERNS = {
    "databricks personal access token": re.compile(r"\bdapi[0-9a-f]{16,}"),
    "json web token": re.compile(r"\beyJ[A-Za-z0-9_\-]{20,}\.[A-Za-z0-9_\-]{10,}"),
    "bearer header with a value": re.compile(r"Bearer\s+[A-Za-z0-9._\-]{20,}"),
    "aws access key id": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "github token": re.compile(r"\bgh[pousr]_[A-Za-z0-9]{30,}"),
    "slack token": re.compile(r"\bxox[baprs]-[A-Za-z0-9\-]{10,}"),
    "api key (sk- style)": re.compile(r"\bsk-[A-Za-z0-9]{20,}"),
    "private key block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "quoted literal assigned to a secret-like name": re.compile(
        r"""(?i)\b[A-Za-z_]*(?:token|secret|passw(?:or)?d|api[_-]?key)[A-Za-z_]*\s*[:=]\s*(?P<q>["'])(?P<v>[^"'\s]{6,})(?P=q)"""),
}
SKIP_DIRS = {"__pycache__", ".git", ".pytest_cache", ".spark-warehouse", "spark-warehouse", "metastore_db", "node_modules"}
SKIP_SUFFIX = {".zip", ".pdf", ".png", ".jpg", ".jpeg", ".gif", ".whl", ".pyc", ".parquet", ".jar", ".ico", ".woff", ".woff2"}
# A value that names where a secret comes from, or is plainly a placeholder, is not a secret.
PLACEHOLDER = re.compile(r"(?i)^(<.*>|\$\{?.*|\{\{.*|your[_-].*|xxx+|\*+|changeme|placeholder|example.*|none|null|env|secret-scope.*)$")


def secret_problems(root: Path):
    """[(relative path, line number, kind)]. Never includes the matched text."""
    out = []
    for f in sorted(Path(root).rglob("*")):
        if not f.is_file() or f.suffix.lower() in SKIP_SUFFIX or any(part in SKIP_DIRS for part in f.relative_to(root).parts):
            continue
        if f.stat().st_size > 2_000_000:
            continue
        try:
            text = f.read_text(encoding="utf-8", errors="strict")
        except (UnicodeDecodeError, OSError):
            continue
        for n, line in enumerate(text.splitlines(), 1):
            for kind, rx in PATTERNS.items():
                for m in rx.finditer(line):
                    if kind.startswith("quoted literal") and PLACEHOLDER.match(m.group("v")):
                        continue
                    out.append((f.relative_to(root).as_posix(), n, kind))
    return out


def test_the_repository_contains_no_token_like_text():
    problems = secret_problems(ROOT)
    assert not problems, f"token-like text found (values are not shown): {problems}"


# ---- plant one of each kind, built at run time, and expect it to be found --------------------------------------------------------

def _plant(tmp_path, line, name="notes.py"):
    (tmp_path / name).write_text(line + "\n", encoding="utf-8")
    return secret_problems(tmp_path)


@pytest.mark.parametrize("kind, build", [
    ("databricks personal access token", lambda: "x = '" + "da" + "pi" + "0123456789abcdef0123456789abcdef" + "'"),
    ("json web token", lambda: "h = '" + "ey" + "J" + "hbGciOiJIUzI1NiIsInR5cCI6IkpX" + "." + "eyJzdWIiOiIxMjM0NTY3" + "'"),
    ("bearer header with a value", lambda: "Authorization: " + "Bear" + "er " + "abcdefghijklmnopqrstuvwxyz0123456789"),
    ("aws access key id", lambda: "k = '" + "AK" + "IA" + "ABCDEFGHIJKLMNOP" + "'"),
    ("github token", lambda: "t = '" + "gh" + "p_" + "A" * 36 + "'"),
    ("slack token", lambda: "t = '" + "xo" + "xb-" + "1234567890-abcdefghij" + "'"),
    ("api key (sk- style)", lambda: "k = '" + "s" + "k-" + "A" * 30 + "'"),
    ("private key block", lambda: "-----BEGIN " + "RSA PRIVATE" + " KEY-----"),
    ("quoted literal assigned to a secret-like name", lambda: "pass" + "word = 'hunter2hunter2'"),
])
def test_each_kind_of_secret_is_found_and_the_value_is_not_echoed(tmp_path, kind, build):
    line = build()
    problems = _plant(tmp_path, line)
    assert [p[2] for p in problems] == [kind], problems
    assert all(line not in str(p) for p in problems), "the report must not contain the secret itself"


def test_reading_a_secret_from_the_environment_or_a_placeholder_is_not_flagged(tmp_path):
    # Built from pieces so that this file itself holds no assignment-shaped text for a plain scanner to flag.
    names = ["tok" + "en", "api_" + "key", "pass" + "word", "sec" + "ret"]
    lines = [names[0] + ' = os.environ["DATABRICKS_' + "TOK" + 'EN"]', "host = os.getenv('DATABRICKS_HOST')",
             names[0] + ' = "<your ' + names[0] + '>"', names[1] + ' = "${' + "API_" + 'KEY}"',
             names[2] + " = '{{" + names[3] + "}}'", names[3] + ' = "your-' + names[3] + '-here"']
    assert _plant(tmp_path, "\n".join(lines)) == []


def test_a_secret_in_a_nested_folder_and_in_a_doc_is_found(tmp_path):
    (tmp_path / "docs" / "labs").mkdir(parents=True)
    (tmp_path / "docs" / "labs" / "notes.md").write_text("use " + "da" + "pi" + "abcdef0123456789abcdef0123 here\n", encoding="utf-8")
    assert [p[0] for p in secret_problems(tmp_path)] == ["docs/labs/notes.md"]


def test_binary_and_cache_folders_are_skipped(tmp_path):
    (tmp_path / "__pycache__").mkdir()
    (tmp_path / "__pycache__" / "x.py").write_text("x = '" + "da" + "pi" + "0123456789abcdef0123456789abcdef'\n", encoding="utf-8")
    (tmp_path / "bundle.zip").write_bytes(b"da" + b"pi" + b"0123456789abcdef0123456789abcdef")
    assert secret_problems(tmp_path) == []
