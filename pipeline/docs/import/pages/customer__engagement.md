> Source document for a Genie Code bulk import into the domain "Customer and Identity > Site Engagement". 3 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Be-back

Synonyms: return visits
Description: A return visit to an event page before the visitor buys a ticket for it.
Owner: marketing_analytics
Related assets: view `pipeline_mlb_dev.semantic.mv_engagement`

## Definition
Be-backs = visits before purchase minus one. A visit is a session that viewed the event. A buyer who purchased on the first visit has zero be-backs.

## Defaults
- Same event only.
- Counted by session, within 30 days before the purchase.
- Only sessions that identity stitching could attribute to the buyer.

# Conversion rate

Synonyms: none
Description: Journeys that ended in a purchase divided by all journeys.
Owner: marketing_analytics
Related assets: view `pipeline_mlb_dev.semantic.mv_engagement`

## Definition
A journey is one person and one event. Conversion rate is journeys with a purchase divided by all journeys, so visitors who never buy are included.

# Price at visit

Synonyms: none
Description: The price in force for an event section at the moment a visitor viewed it.
Owner: marketing_analytics
Related assets: table `pipeline_mlb_dev.silver.tix_price_change`

## Definition
Price at visit is found by an as-of lookup: the latest price change at or before the view time, for the event and section viewed.

## Use
Comparing price at first visit with price at purchase shows whether prices fell while the visitor was deciding. Buyers alone cannot prove cause; compare with visitors who did not buy.
