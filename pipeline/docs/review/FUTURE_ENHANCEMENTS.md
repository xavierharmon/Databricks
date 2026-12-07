# Future enhancements: Genie Ontology alignment and platform roadmap

Written 2026-12-04. Based on a read of the repo (pipeline/README.md, docs/PROJECT_CONTEXT.md, catalog/, contracts/, lakehouse/, ardoq/, app/, policy/, tools/) and web research. Nothing in the repo was modified.

## 1. What Databricks released (research)

### 1.1 Verified facts

| Topic | Finding | Source |
|---|---|---|
| Name and purpose | "Genie Ontology" is a unified context layer: a business-aware map of the organization for AI agents (Genie One, Genie Code). It combines **modeled knowledge** (you define and govern it) with **learned knowledge** (harvested automatically). | [Docs: Genie Ontology](https://docs.databricks.com/aws/en/genie/genie-ontology) |
| Status | Blog announces **GA on 2026-11-11**: Ontology Snippets, UC Domains and Subdomains, UC Pages, Workday org directory, Genie Search. **Ontology Manager (visual curation) and external knowledge sources (Power BI semantic models; Tableau/Sigma later) are "coming soon in Beta".** | [Announcing GA of Genie Ontology](https://www.databricks.com/blog/announcing-ga-genie-ontology) |
| Modeled layer = "Unity Catalog semantics" | Four parts: **metric views** (KPIs), **domains** (business areas), **Pages** (definitions), **certification** (trust). Modeled knowledge wins over learned knowledge on conflict. | [Docs: Genie Ontology](https://docs.databricks.com/aws/en/genie/genie-ontology); [UC semantics](https://docs.databricks.com/aws/en/uc-semantics) |
| Learned layer | Stored as **snippets** (metric definitions, authoritative sources, business rules) harvested from metric views, dashboards, SQL queries, notebooks, Genie agents, and external tool runs visible in query history (e.g. dbt). Ranked by **OntoRank** (source authority, certification, people expertise, popularity, recency). | Docs page above; GA blog |
| Pages | Fields: domain, owner, synonyms, description, rich body, related assets, sources. Created via UI, Genie Code (from assets, files, links, MCP tools like Confluence/Slack/GitHub), or bulk import. **A REST API with full CRUD exists.** Draft -> published workflow; permissions inherited from the domain (`MANAGE PAGES`); curators can certify/deprecate via system tags; audit under the `pages` service in `system.access.audit`. | [Docs: Pages](https://docs.databricks.com/aws/en/uc-semantics/pages.md); [Pages blog, 2026-09-22](https://www.databricks.com/blog/unity-catalog-pages-governed-home-your-business-knowledge-genie-ontology) |
| Domains | Domains/subdomains and the Discover page reported GA since 2026-10-08; Domains REST API reported Beta (from search-result summaries, not read directly). | [Atlan status page](https://atlan.com/know/ai-agent/databricks/unity-catalog-business-glossary-domains-which-features-are-ga-preview/) |
| Operating guidance | Six layers: data foundation, metadata enrichment (comments, tags), metric views, context-rich assets (certify trusted ones), governance, **evaluation via benchmarks and feedback loops**. Start with one high-value domain. | [Operationalizing Genie Ontology](https://www.databricks.com/blog/operationalizing-genie-ontology-your-data-stack) |
| Cost and limits | Currently no charge for curating snippets (may change). No customer-managed keys for snippets/Pages. Pages need the compliance security profile for specific standards; not in AWS GovCloud. External-knowledge snippets are account-wide visible. | Docs pages above |
| Independent commentary | "Ranking the most trusted definition is not the same as having a correct one": the ranking picks a winner, not consensus. | [Hiflylabs, 2026-07-29](https://hiflylabs.com/blog/2026/7/29/how-to-prepare-for-databricks-genie-ontology) |
| Vendor benchmark | Databricks claims 91% pass rate vs 45-58% for other agents (built with Turing). Vendor-reported; not independently verified. | GA blog |

### 1.2 Could not verify (stated plainly)

- **There is no user-authored "ontology file".** I found no YAML/SQL/DDL syntax for defining ontology classes, relationships or a knowledge graph directly. The ontology is *derived* from UC semantics (metric views, domains, Pages, certification, tags/comments) plus learned snippets. "Concepts and relationships" in the OWL/RDF sense are not a documented authoring surface; any such mapping below is our own modeling convention.
- Exact REST endpoint paths and payload schemas for Pages/Domains: docs say CRUD exists; I did not retrieve the API reference. Beta/GA labels conflict between sources (Pages blog said Beta on 2026-09-22; GA blog and docs say GA by 2026-11-11). Re-check the current API reference before running anything.
- Ontology Manager and any SQL/API for promoting snippets: announced as upcoming Beta; no details found.
- Whether Genie *spaces* consume the ontology identically to Genie One (docs name Genie One and Genie Code). Verify in a workspace.
- Availability on Free Edition or the user's cloud/region. Verify.
- No documented Ardoq integration with Genie Ontology; the Ardoq fit below is our design.
- Several fetches were summarized by a small model, so wording above is paraphrased; confirm details on the source pages.

## 2. What the repo already has (mapping basis)

- `catalog/domains.yml` (domains, subdomains, owners, governed tag_key), `catalog/pages/<domain>/*.yml` (page, domain, title, synonyms, description, owner, state, related_assets, sources, body), `catalog/products/*.yml` (data products). These already mirror the UC Domains/Pages field model almost one to one.
- `tools/catalog_tool.py`: lint, render, `tags-apply`, and `publish` against the Domains/Pages Beta APIs (never run against a real workspace).
- Contracts (source/silver/gold/semantic) with `domain:` fields; semantic contracts for FBL and Lahman; metric view SQL in `sql/metric_views` and `sql/fbl/metric_views`; `sql/governance` (comments, tags, grants, certification).
- DQ engine, quarantine, policy (`policy/dq_actions.yml`), plans, report; `ardoq/sync_to_ardoq.py`; read-only Streamlit app reading gold and ml tables; `tools/train_models.py`.
- Known gaps (PROJECT_CONTEXT section 12): **no tix semantic contracts or metric views** though pages and products reference `tix.semantic.mv_sales` / `mv_installments`; `.github/` workflows absent; nothing proven in a workspace; whole-file reads each run.

Key insight: the repo already authors the *modeled* half of the ontology. The highest-leverage work is finishing the tix semantic layer and proving the publish path, not inventing new structures.

## 3. Ontology recommendations

### 3.1 Concept map (repo asset -> UC semantics / ontology input)

| Repo asset | Ontology/UC semantics element | Notes |
|---|---|---|
| `catalog/domains.yml` domains + subdomains | UC Domains/Subdomains (governed tag per domain) | Already 1:1. Keep `id` stable; tag_key links assets. |
| `catalog/pages/**` | UC Pages (concepts: Total earnings, Closed sale, Be-back, Identity stitching) | Synonyms give the main Genie lift: add business phrasing ("take rate", "flip"). Several pages currently have empty synonyms (e.g. sale-type). |
| Page `related_assets` | Page "Related assets" | Point to metric views first, gold tables second; this grounds a concept in data. |
| Metric view dimensions/measures with comments/synonyms | Modeled KPIs; also harvested as snippets | Verify exact metric view YAML keys for comments/synonyms against current docs. |
| Semantic contracts | Single source that generates the metric view and its descriptions | One YAML -> metric view + comments + certification, no drift. |
| Gold contracts (descriptions, PK/FK) | Table/column comments; join relationships | Practical stand-in for ontology "relationships": PK/FK constraints and metric view joins. |
| `sql/governance/40_certification.sql` | Certification (certified/deprecated) | Certify only after the DQ gate passes (3.3). |
| Data products | No documented ontology element | Keep as repo/Ardoq concept; optionally render one Page per product. |
| DQ rules / quarantine policy | Business-rule snippets | Publish key rules in Page bodies ("closed sale = >= 80% recouped") so Genie can cite them. |

### 3.2 Generating ontology inputs from existing YAML

1. **Finish tix semantic contracts first** (`contracts/tix/semantic/` for mv_sales, mv_installments, customer engagement) and generate metric view SQL from them. Pages already reference these names; `catalog_tool.py lint` should then pass.
2. **Generator** `tools/build_semantics.py` (new): from semantic + gold contracts emit (a) metric view definitions with comments and synonyms, (b) `COMMENT ON` statements, (c) tag statements, (d) Page stubs for measures lacking a Page. Lint fails when a published measure has no Page, or a Page has no related asset.
3. **Synonym harvest**: add `synonyms:` to contract columns and measures; lint requires at least one per published measure; reuse the same list in the Page and the metric view.
4. **Publish path**: show `catalog_tool.py publish` dry-run output as a diff in CI; apply to a dev workspace only, behind a flag, after re-reading the current Pages/Domains API reference.
5. **Relationships**: derive `relationships.json` from FK declarations in gold contracts; render Mermaid in docs and feed the metric view `joins`. Do not describe it as a Databricks ontology graph.

### 3.3 Trust signals (OntoRank inputs)

- Certify only assets passing DQ in the latest run; deprecate automatically on failure or on contract retirement. Wire report stage -> certification step.
- Remove stale scratch tables, `*_stage` leftovers and duplicate queries in dev; recency and popularity influence ranking, so noise dilutes authority.
- One canonical definition per term. FBL and Lahman both define batting average/OPS: scope pages by domain to avoid conflicting winners.

### 3.4 Ardoq fit

Ardoq stays the enterprise-architecture system of record; Genie Ontology is the agent context layer.
- Extend `sync_to_ardoq.py` so Business Term components come from `catalog/pages` (owner, synonyms, domain) as well as `governance.business_glossary`; "defines" references come from Page `related_assets`.
- Add Domain and Data Product component types ("owns" from `owners`, "contains" from domain membership) and a certification-state field.
- One-way flow: repo YAML -> Databricks Pages and -> Ardoq. Do not edit definitions in Ardoq, to avoid three-way conflicts.
- Note: the Ardoq connector in this tooling environment requires authorization before use; not exercised here.

### 3.5 Evaluating Genie accuracy

- Benchmark set per domain: 25-50 questions with expected SQL/answer, seeded from `app/data.py` QUERIES (earnings by sale type, closed sales by plan length, be-backs, conversion by price drop) and the FBL answer key (planted DQ truths give known-right answers).
- Store as `eval/genie_benchmarks.yml`; run via Genie space benchmarks or the Genie Conversation API from a Job; log pass rate to `governance.genie_eval_runs` beside `ml_model_runs` (verify API availability).
- Re-run before/after every change to Pages, synonyms or metric views, including an A/B with and without Pages. Gate on a minimum pass rate; break down by category (synonym, join, time filter, ambiguous term).
- Adversarial cases: the 900 lb player (P027), voids/corrections (not modeled), ambiguous "revenue" (fees only vs fees + owned-inventory profit).
- Treat the vendor 91% claim as marketing; our own set is the measure.

## 4. Other enhancements

Effort: S = days, M = 1-3 weeks, L = 1+ month.

| # | Idea | Value | Effort | Prerequisites | First step |
|---|---|---|---|---|---|
| 1 | tix metric views + semantic contracts | Unblocks pages, app, Genie, Ardoq; closes biggest known gap | M | Gold tix tables validated in a workspace | Write `mv_sales` contract; run one `CREATE VIEW ... WITH METRICS` in dev to confirm `MEASURE()` types |
| 2 | CI/CD with bundles (restore ci/deploy/contracts workflows; bundle jobs for runner, sync, catalog publish) | Repeatable deploys, lint gate, drift detection | M | GitHub secrets/OIDC, dev and prod catalogs | PR workflow: `databricks bundle validate` + pytest + contract and catalog lint |
| 3 | Lakeflow Jobs orchestration (file-arrival trigger on landing Volume; run-if conditions mirroring failure policy) | Removes manual runs | S-M | Existing job YAML in `resources/` | Bundle job for `run_pipeline.py` on a schedule, then file-arrival trigger |
| 4 | Lakeflow Spark Declarative Pipelines for bronze->silver->gold | Incremental processing, built-in expectations, lineage; fixes whole-file-read cost | L | Contract -> expectation mapping; decide whether custom quarantine semantics survive | Prototype the tix ticket ledger with Auto Loader + contract-generated expectations; compare cost and DQ parity |
| 5 | Incremental merge loads (interim if #4 deferred) | Cost | M | Watermark column per contract | Add an incremental load mode to one source contract |
| 6 | Lakehouse / data quality monitoring | Drift, freshness, null-rate trends beyond row-level DQ | M | UC tables, serverless | Enable on `fact_ticket_transfer` and `ml` score tables; alert on freshness and drift |
| 7 | System tables observability | Job cost, lineage, audit (including `pages` events), Genie/query usage | S | System schemas enabled | `governance.v_pipeline_cost` over `system.billing.usage` joined to job tags; dashboard |
| 8 | AI/BI dashboards on metric views | Governed visuals; certified dashboards feed ontology ranking; less custom code | S-M | #1 | Rebuild the Sales tab as a dashboard on `mv_sales` and certify it |
| 9 | Databricks Apps improvements: query metric views, on-behalf-of-user auth, caching, deploy via bundle, test in workspace | Governed numbers, per-user access | M | #1; app proven in workspace (docs say it has not been) | Deploy to dev; swap one `QUERIES` entry for a `MEASURE()` query |
| 10 | Lakebase for low-latency serving of ML scores/lookups | Real-time reads for an app or front end | M-L | Regional availability; synced tables from `ml.*` | Sync one score table; compare read latency with the warehouse |
| 11 | ABAC / column masks / row filters driven by contracts | PII (customer person, identity stitching) protected declaratively | M | Governed PII tags; tag-based policy support | Add `classification: pii` to customer contracts; generate masks in `sql/governance/` |
| 12 | ML features for tix (`feature_purchase_propensity`, `feature_plan_risk`): UC feature tables with keys and timestamps, point-in-time lookups, model registry, batch scoring Job, drift monitoring | Production ML path, reusable features | M-L | Validated features (time split already enforced) | Register features with a timestamp key; register best model in UC; schedule scoring |
| 13 | MCP / agent integration: managed MCP for metric views and Genie space; repo tool/skill exposing contract lint and run report; Confluence/Slack MCP for Pages bulk import | Agents answer governed questions; faster steward onboarding | M | #1, Pages published, AI Gateway policy | Create a Genie space on tix semantic views; test via its MCP endpoint from a dev client |
| 14 | Hygiene | Fewer surprises | S | none | Untrack `__pycache__`, fix README/PROJECT_CONTEXT drift, decide PLR-008 quarantine, model voids/corrections |
| 15 | Genie space configuration as code (instructions, sample questions, trusted SQL, benchmarks) in `catalog/genie/` | Reproducible Genie behavior | M | #1; space API availability (verify) | Export one hand-built space and store as YAML |

## 5. Phased roadmap

### Now (0-6 weeks): make the semantic layer real
1. Prove pipeline and app in a dev workspace (metric views, Volume bundles, publish are all flagged untested).
2. tix semantic contracts + metric views (#1); lint clean.
3. Restore CI (#2) and hygiene (#14).
4. Re-read the current Pages/Domains API docs; dry-run then apply `catalog_tool publish` to dev only; add synonym lint (3.2).
5. First Genie space on `mv_sales`/`mv_installments` plus a 25-question benchmark (3.5).

### Next (6-16 weeks): trust, observability, serving
- Certification wired to DQ results (3.3); monitoring (#6); cost views (#7).
- Dashboards (#8), app on metric views (#9), Lakeflow Jobs triggers (#3).
- Ardoq sync extended to Pages, Domains and products (3.4).
- ABAC and masks (#11); Genie space as code (#15); MCP trial (#13).
- When Ontology Manager Beta arrives, use it for gap review only; keep the repo as source of truth so UI edits do not silently diverge.

### Later (4+ months): scale and productionize
- Lakeflow Spark Declarative Pipelines migration (#4) with contract-generated expectations; incremental loads.
- Feature tables, model serving (#12); Lakebase serving (#10).
- External knowledge sources (Power BI/Tableau) if used; cross-domain relationships; revisit pricing when snippet curation becomes billable.

## 6. Risks

- Beta/GA labels and API shapes shifted within weeks; pin to current docs at implementation time.
- Ranking picks a winner, not truth: duplicate or stale definitions will hurt answers.
- Publishing to a real workspace has never been exercised; keep dry-run default and dev-only until proven.
- No customer-managed keys for snippets/Pages; check against encryption requirements before publishing sensitive concepts.

## Sources

- https://www.databricks.com/blog/announcing-ga-genie-ontology (GA 2026-11-11)
- https://docs.databricks.com/aws/en/genie/genie-ontology
- https://docs.databricks.com/aws/en/uc-semantics/pages.md
- https://www.databricks.com/blog/unity-catalog-pages-governed-home-your-business-knowledge-genie-ontology (2026-09-22)
- https://www.databricks.com/blog/operationalizing-genie-ontology-your-data-stack
- https://hiflylabs.com/blog/2026/7/29/how-to-prepare-for-databricks-genie-ontology (2026-07-29)
- https://atlan.com/know/ai-agent/databricks/unity-catalog-business-glossary-domains-which-features-are-ga-preview/
