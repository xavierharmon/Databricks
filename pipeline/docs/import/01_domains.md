# Step 1: create the domains (in this order)

_Generated from catalog/domains.yml by `python tools/catalog_tool.py bulk-export`. Edit the YAML, not this file._

Databricks has no file import for domains. Create them in the UI (Discover, then Create domain), parents before subdomains. A governed tag must exist first: pick or create it in the same dialog. The `tag` Job task later puts the tables into the domain by setting that tag key on them, so the tag key MUST come out exactly as written below.


## 1. Baseball Operations

- Level: top-level domain
- Governed tag: `baseball_operations`
- Display name: Baseball Operations
- Subtitle (required): The Fictional Baseball League: teams, players and batting
- Description (required): Everything about how the Fictional Baseball League is run on the field. Source of the shared team reference used by the ticketing domain.
- Owners (optional; names from our YAML, pick the matching person or group, or leave blank): technical data_engineering; business baseball_ops
- Glossary terms to import into it: 3 (file `pages/baseball_operations.md`)

## 2. Events and Venues

- Level: top-level domain
- Governed tag: `events`
- Display name: Events and Venues
- Subtitle (required): Sports and special events in one catalog
- Description (required): Every ticketed occasion (baseball, football, basketball, concerts), where it happens, who takes part, and how it is tagged.
- Owners (optional; names from our YAML, pick the matching person or group, or leave blank): technical data_engineering; business event_programming
- Glossary terms to import into it: 3 (file `pages/events.md`)

## 3. Sales and Ticketing

- Level: top-level domain
- Governed tag: `sales`
- Display name: Sales and Ticketing
- Subtitle (required): Every ticket sale, fee, profit and payment
- Description (required): The ticket ledger (primary, resale, buyback and company resale), fees, owned-inventory profit, and installment payment plans.
- Owners (optional; names from our YAML, pick the matching person or group, or leave blank): technical data_engineering; business sales_ops
- Glossary terms to import into it: 0

## 4. Sales and Ticketing > Ticket Ledger

- Level: subdomain of **Sales and Ticketing** (create the parent first). Databricks prefixes the new tag with the parent's tag key, so type the part after the slash.
- Governed tag you should end up with: `sales/ledger` (type `ledger` if the dialog asks for the name; if the tag it produces differs, stop and tell me)
- Display name: Ticket Ledger
- Subtitle (required): Who owned each ticket, and what every transfer earned
- Description (required): One row per ownership transfer, with fees, buyback cost and profit.
- Glossary terms to import into it: 5 (file `pages/sales__ledger.md`)

## 5. Sales and Ticketing > Payments and Plans

- Level: subdomain of **Sales and Ticketing** (create the parent first). Databricks prefixes the new tag with the parent's tag key, so type the part after the slash.
- Governed tag you should end up with: `sales/payments` (type `payments` if the dialog asks for the name; if the tag it produces differs, stop and tell me)
- Display name: Payments and Plans
- Subtitle (required): Installment plans and closed sales
- Description (required): Orders, payment attempts, refunds, and the closed-sale definition (80 percent recouped).
- Glossary terms to import into it: 2 (file `pages/sales__payments.md`)

## 6. Customer and Identity

- Level: top-level domain
- Governed tag: `customer`
- Display name: Customer and Identity
- Subtitle (required): Who customers are and how they behave on the site
- Description (required): Customer records, identity resolution across devices and logins, site visits, be-backs and the prices customers saw.
- Owners (optional; names from our YAML, pick the matching person or group, or leave blank): technical data_engineering; business marketing_analytics
- Glossary terms to import into it: 0

## 7. Customer and Identity > Identity Resolution

- Level: subdomain of **Customer and Identity** (create the parent first). Databricks prefixes the new tag with the parent's tag key, so type the part after the slash.
- Governed tag you should end up with: `customer/identity` (type `identity` if the dialog asks for the name; if the tag it produces differs, stop and tell me)
- Display name: Identity Resolution
- Subtitle (required): Records, browsers and people
- Description (required): How duplicate customer records and anonymous browsers are linked to one person, and how much we trust each link.
- Glossary terms to import into it: 3 (file `pages/customer__identity.md`)

## 8. Customer and Identity > Site Engagement

- Level: subdomain of **Customer and Identity** (create the parent first). Databricks prefixes the new tag with the parent's tag key, so type the part after the slash.
- Governed tag you should end up with: `customer/engagement` (type `engagement` if the dialog asks for the name; if the tag it produces differs, stop and tell me)
- Display name: Site Engagement
- Subtitle (required): Visits, be-backs and price at visit
- Description (required): Web analytics measures built on resolved visitors.
- Glossary terms to import into it: 3 (file `pages/customer__engagement.md`)

## 9. Data Platform

- Level: top-level domain
- Governed tag: `data_platform`
- Display name: Data Platform
- Subtitle (required): How the lakehouse itself works
- Description (required): Platform terms every data user meets: medallion layers, data contracts, data products, quarantine.
- Owners (optional; names from our YAML, pick the matching person or group, or leave blank): technical data_engineering; business data_governance
- Glossary terms to import into it: 4 (file `pages/data_platform.md`)

A new domain starts as a draft. **Publish every domain (the Publish button) before you import its Pages.** In the first test, a published Page was ignored by Genie One until its DOMAIN was published; after that, Genie One cited the Page and used its wording.
