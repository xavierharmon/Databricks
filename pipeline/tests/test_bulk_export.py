"""Tier A (no Spark): the files for the UI bulk import match the catalog YAML.

Why: Databricks has no file import for domains and imports Pages only through a Genie Code conversation. We therefore generate the documents it reads and
the sheet for the forms, and these tests keep them true: nothing dropped, nothing stale, and nothing that would split a term in two.
"""
import importlib.util
import re
import sys
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parent.parent
TOOLS = PIPELINE / "tools"
if not (TOOLS / "catalog_tool.py").exists():
    pytest.skip("tools/ is not present (the synced Volume keeps it inside the zip)", allow_module_level=True)

spec = importlib.util.spec_from_file_location("catalog_tool_for_bulk", TOOLS / "catalog_tool.py")
CT = importlib.util.module_from_spec(spec)
sys.modules["catalog_tool_for_bulk"] = CT
spec.loader.exec_module(CT)

CAT = CT.load_catalog(PIPELINE / "catalog")
FILES = CT.bulk_files(CAT)


def _h1(text):
    """Level-1 heading lines outside code fences."""
    out, fence = [], False
    for line in text.splitlines():
        if line.startswith("```"):
            fence = not fence
        if not fence and line.startswith("# "):
            out.append(line[2:].strip())
    return out


def test_every_term_is_one_level_1_heading_in_its_domains_file_and_nowhere_else():
    by_dom = {}
    for p in CAT["pages"]:
        by_dom.setdefault(p["domain"], []).append(p["title"])
    for dom, titles in by_dom.items():
        text = FILES[f"pages/{dom.replace('/', '__')}.md"]
        assert sorted(_h1(text)) == sorted(titles), f"{dom}: the file's '# ' headings must be exactly its terms (a body line starting with '# ' would split a term)"


def test_every_body_is_carried_over_word_for_word_with_its_synonyms_and_description():
    for p in CAT["pages"]:
        text = FILES[f"pages/{p['domain'].replace('/', '__')}.md"]
        assert p["body"].strip("\n") in text, p["title"]
        assert f"Description: {p['description']}" in text, p["title"]
        for s in p.get("synonyms") or []:
            assert s in text, f"{p['title']}: synonym {s}"


def test_the_domain_sheet_lists_every_domain_with_parents_before_subdomains():
    sheet = FILES["01_domains.md"]
    order = [d["id"] for d in CAT["domains"]]
    pos = {}
    for d in CAT["domains"]:
        m = re.search(rf"Governed tag[^\n]*`{re.escape(d['tag_key'])}`", sheet)
        assert m, f"{d['id']} missing from the sheet"
        pos[d["id"]] = m.start()
    for d in CAT["domains"]:
        if d["parent"]:
            assert pos[d["parent"]] < pos[d["id"]], f"{d['id']} is listed before its parent"
    assert len(order) == len(set(order))
    for d in CAT["domains"]:
        assert d["subtitle"] in sheet and d["description"] in sheet, f"{d['id']}: required fields (subtitle, description) must be on the sheet"


def test_there_is_one_file_and_one_prompt_per_domain_that_has_terms_and_no_other_files():
    with_terms = {p["domain"] for p in CAT["pages"]}
    assert {k for k in FILES if k.startswith("pages/")} == {f"pages/{d.replace('/', '__')}.md" for d in with_terms}
    prompts = FILES["02_genie_code_prompts.md"]
    assert prompts.count("Bulk import Pages into the domain") == len(with_terms)
    for p in CAT["pages"]:
        assert p["domain"] in {d["id"] for d in CAT["domains"]}, f"{p['page']}: domain not defined"


def test_the_files_on_disk_are_what_the_generator_writes_now():
    """Edit catalog/ and forget to regenerate: this fails. Fix: python tools/catalog_tool.py bulk-export"""
    root = PIPELINE / "docs" / "import"
    on_disk = {str(f.relative_to(root)).replace("\\", "/"): f.read_bytes().decode("utf-8") for f in root.rglob("*.md")}
    assert set(on_disk) == set(FILES), f"file list differs: {sorted(set(on_disk) ^ set(FILES))}"
    stale = [k for k in FILES if on_disk[k] != FILES[k]]
    assert not stale, f"stale (run python tools/catalog_tool.py bulk-export): {stale}"


def test_export_removes_a_term_file_that_no_longer_has_terms(tmp_path):
    CT.bulk_export(CAT, tmp_path)
    (tmp_path / "pages" / "gone__domain.md").write_text("old")
    CT.bulk_export(CAT, tmp_path)
    assert not (tmp_path / "pages" / "gone__domain.md").exists()
    assert (tmp_path / "pages" / "data_platform.md").exists()
