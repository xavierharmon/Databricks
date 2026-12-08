> Source document for a Genie Code bulk import into the domain "Data Platform". 4 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Data contract

Synonyms: none
Description: A written agreement about a dataset: its columns, rules, owner and promises.
Owner: data_governance
Related assets: table `pipeline_mlb_dev.silver.fbl_team`

## Definition
A data contract (Open Data Contract Standard) is a YAML file the pipeline reads on every run. It lists the columns and types, the quality rules and what happens to rows that break them, and who owns the data. The pipeline's behaviour is generated from it.

# Data product

Synonyms: none
Description: A packaged, owned, discoverable set of datasets built from one or more contracts.
Owner: data_governance
Related assets: none

## Definition
A data product (Open Data Product Standard) wraps contract-backed outputs with a name, owner, purpose, versions and support details. Consumers find and trust products; contracts handle dataset-level mechanics.

# Medallion architecture

Synonyms: none
Description: Bronze, silver and gold layers, each with one job.
Owner: data_governance
Related assets: none

| Layer | Job |
| --- | --- |
| Bronze | Land data as delivered, all text. Nothing is judged. |
| Silver | Type, clean, deduplicate, apply quality rules. Bad rows are quarantined, not deleted. |
| Gold | Business-ready tables, audited in staging before they are published. |
| Semantic | Governed metric views over gold. |

# Quarantine

Synonyms: rejected rows
Description: Where rows that break a rule are kept, with their original record and the reason.
Owner: data_governance
Related assets: none

## Definition
A rejected row is removed from the clean table and written to the quarantine table with its original record, the rule ids that rejected it, and a status. It is returned to the source owner to fix; nothing is silently deleted.
