-- tix sales and earnings for consumers. Governed by contract tix.semantic.mv_sales.
-- Source grain is ONE OWNERSHIP TRANSFER (a row of the ticket ledger). Total earnings = fee revenue + owned-inventory profit and
-- deliberately does NOT include the ticket price of primary sales (see the catalog page "Total earnings").
CREATE OR REPLACE VIEW {{catalog}}.semantic.mv_sales
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "tix ticket sales and company earnings. Source grain is one ownership transfer. Total earnings is fee revenue plus owned-inventory profit and excludes the ticket price on primary sales. Revenue is reported on the sale date; corrections and voids are not modelled yet."
source: {{catalog}}.gold.tix_fact_ticket_transfer

joins:
  - name: event
    source: {{catalog}}.gold.tix_dim_event
    'on': source.event_id = event.event_id
    rely:
      at_most_one_match: true

fields:
  - name: sale_type
    expr: source.sale_type
    display_name: "Sale type"
    synonyms: ["transfer type", "kind of sale"]
    comment: "Kind of ownership transfer (for example primary or resale)."
  - name: sale_month
    expr: DATE_TRUNC('MONTH', source.sale_ts)
    display_name: "Sale month"
    synonyms: ["month"]
    comment: "Month of the sale, from the sale timestamp."
  - name: event_category
    expr: source.event_category
    display_name: "Event category"
    synonyms: ["category"]
    comment: "Event category on the ledger row."
  - name: sport
    expr: event.sport
    display_name: "Sport"
    comment: "Sport of the event."
  - name: league
    expr: event.league
    display_name: "League"
    comment: "League of the event."
  - name: city
    expr: event.city
    display_name: "Venue city"
    synonyms: ["venue city"]
    comment: "City of the event venue."

measures:
  - name: transfers
    expr: COUNT(1)
    display_name: "Transfers"
    synonyms: ["sales", "ticket sales", "number of sales"]
    comment: "Number of ownership transfers."
  - name: fee_revenue
    expr: SUM(source.fee_total)
    display_name: "Fee revenue"
    synonyms: ["fees", "fee income"]
    comment: "Sum of buyer and seller fees."
  - name: owned_inventory_profit
    expr: SUM(source.owned_inventory_profit)
    display_name: "Owned-inventory profit"
    synonyms: ["inventory profit", "profit on owned tickets"]
    comment: "Profit on tickets the company owned: sale price minus cost basis."
  - name: total_earnings
    expr: SUM(source.fee_total + source.owned_inventory_profit)
    display_name: "Total earnings"
    synonyms: ["earnings", "company earnings"]
    comment: "Fee revenue plus owned-inventory profit. Excludes primary ticket price."
  - name: avg_fee_per_transfer
    expr: SUM(source.fee_total) / NULLIF(COUNT(1), 0)
    display_name: "Average fee per transfer"
    synonyms: ["fee per sale"]
    comment: "Fee revenue divided by transfers."
$$;
