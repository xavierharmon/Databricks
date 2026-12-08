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

if not (PIPELINE / "contracts").is_dir():
    pytest.skip("contracts/ is not present: related assets are resolved from the contracts", allow_module_level=True)

CAT = CT.load_catalog(PIPELINE / "catalog")
CONTRACTS = CT.load_contracts([str(PIPELINE / "contracts")])
FILES = CT.bulk_files(CAT, CONTRACTS)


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
    CT.bulk_export(CAT, tmp_path, CONTRACTS)
    (tmp_path / "pages" / "gone__domain.md").write_text("old")
    CT.bulk_export(CAT, tmp_path, CONTRACTS)
    assert not (tmp_path / "pages" / "gone__domain.md").exists()
    assert (tmp_path / "pages" / "data_platform.md").exists()


def test_related_assets_are_unity_catalog_names_never_product_ids():
    """The first import wrote `fbl.gold.dim_team`: `fbl` is a data product, not a catalog, so Genie Code could not find it and guessed. Every related asset must be
    catalog.schema.table in the pipeline catalog, and must be the table the contract says is physically written."""
    pages = {k: v for k, v in FILES.items() if k.startswith("pages/")}
    seen = 0
    for name, text in pages.items():
        for line in (l for l in text.splitlines() if l.startswith("Related assets:")):
            if line == "Related assets: none":
                continue
            for kind, ref in re.findall(r"(table|view) `([^`]+)`", line):
                seen += 1
                assert ref.startswith(CT.UC_CATALOG + "."), f"{name}: {ref} is not in {CT.UC_CATALOG}"
                assert ref.count(".") == 2, f"{name}: {ref} is not catalog.schema.table"
                assert not ref.startswith(("fbl.", "tix.")), f"{name}: {ref} starts with a product id"
    assert seen >= 20, "expected the related assets of the existing terms to be present"
    for p in CAT["pages"]:
        for a in p.get("related_assets") or []:
            kind, ref = CT.asset_ref(a, CONTRACTS)
            assert ref in FILES[f"pages/{p['domain'].replace('/', '__')}.md"], f"{p['page']}: {ref}"


def test_an_asset_that_cannot_be_resolved_stops_the_export_instead_of_writing_a_wrong_name():
    cat = {**CAT, "pages": [dict(CAT["pages"][0], related_assets=[{"kind": "contract", "name": "fbl.gold.no_such_table"}])]}
    with pytest.raises(ValueError, match="no_such_table"):
        CT.bulk_files(cat, CONTRACTS)


def test_the_prompts_ask_for_the_unity_catalog_links_and_a_go_ahead_and_not_to_publish():
    prompts = FILES["02_genie_code_prompts.md"]
    for must in ("Unity Catalog names", "wait for my go-ahead", "Do not publish them", "leave the Page owner unset"):
        assert must in prompts, must
    assert "Create them as drafts" not in prompts, "the first import ignored this and published; the prompt must say what we actually want"


def test_the_sheet_and_readme_say_the_domain_must_be_published_before_its_pages_reach_genie_one():
    assert "Publish every domain" in FILES["01_domains.md"] and "before you import its Pages" in FILES["01_domains.md"]
    assert "Publish the domain, not just the Pages" in FILES["README.md"]
