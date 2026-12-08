> Source document for a Genie Code bulk import into the domain "Customer and Identity > Identity Resolution". 3 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Customer record versus person

Synonyms: none
Description: A person can have more than one customer record; analytics counts people.
Owner: marketing_analytics
Related assets: table `pipeline_mlb_dev.silver.tix_customer`

## Definition
A customer record is one row in the customer system. A person is the real individual. Two records are merged into one person when they share an email hash, or share both a phone hash and a postal code.

# Identity stitching

Synonyms: none
Description: Linking anonymous browsers and customer records to one person, ranked by how much each signal is trusted.
Owner: marketing_analytics
Related assets: table `pipeline_mlb_dev.gold.tix_fact_session_identity`

## Signals, strongest first
1. The session logged in.
2. The session bought, and the order belongs to a customer.
3. A guest checkout carried an email hash matching a customer.
4. A new browser id after a cookie reset shares a fingerprint that belongs to exactly one person (probable).

## Retroactive
Once a browser id is linked, its earlier anonymous sessions belong to that person too, but only if the browser id points at exactly one person.

# Shared device

Synonyms: none
Description: A browser id that is linked to two or more people, such as a household computer.
Owner: marketing_analytics
Related assets: table `pipeline_mlb_dev.gold.tix_fact_session_identity`

## Rule
Only sessions with their own evidence (a login or a purchase) are attributed on a shared device. The rest are left ambiguous on purpose, because guessing creates false merges.
