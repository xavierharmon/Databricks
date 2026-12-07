-- tix visitor engagement for consumers. Governed by contract tix.semantic.mv_engagement.
-- Source grain is ONE JOURNEY: one person and one event, whether or not they bought. Conversion therefore includes visitors who never bought.
CREATE OR REPLACE VIEW {{catalog}}.semantic.mv_engagement
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "tix visitor engagement. Source grain is one journey (a person and an event, bought or not). Conversion rate is purchases over all journeys. Be-backs are return visits before a purchase. People is a distinct count and cannot be summed across groups."
source: {{catalog}}.gold.tix_fact_purchase_journey

joins:
  - name: event
    source: {{catalog}}.gold.tix_dim_event
    'on': source.event_id = event.event_id
    rely:
      at_most_one_match: true

fields:
  - name: event_category
    expr: event.event_category
    display_name: "Event category"
    synonyms: ["category"]
    comment: "Category of the event the journey is about."
  - name: sport
    expr: event.sport
    display_name: "Sport"
    comment: "Sport of the event."
  - name: league
    expr: event.league
    display_name: "League"
    comment: "League of the event."
  - name: sale_type
    expr: source.sale_type
    display_name: "Sale type"
    comment: "Kind of sale when the journey ended in a purchase."
  - name: saw_price_drop
    expr: CASE WHEN source.price_drops_since_first_visit > 0 THEN 'yes' ELSE 'no' END
    display_name: "Saw a price drop"
    synonyms: ["price dropped"]
    comment: "yes when a price change below the first-visit price happened between the first visit and the purchase. Always no for a person who did not buy."

measures:
  - name: journeys
    expr: COUNT(1)
    display_name: "Journeys"
    comment: "Number of person-and-event journeys, bought or not."
  - name: purchases
    expr: SUM(source.purchased)
    display_name: "Purchases"
    synonyms: ["buyers", "conversions"]
    comment: "Journeys that ended in a purchase."
  - name: conversion_rate
    expr: SUM(source.purchased) / NULLIF(COUNT(1), 0)
    display_name: "Conversion rate"
    synonyms: ["conversion"]
    comment: "Purchases divided by all journeys."
  - name: visits
    expr: SUM(source.visits)
    display_name: "Visits"
    comment: "Sessions that viewed the event."
  - name: be_backs
    expr: SUM(source.be_backs)
    display_name: "Be-backs"
    synonyms: ["return visits"]
    comment: "Return visits: sessions that viewed the event beyond the first one. For a buyer, counted up to and including the purchase session; for a non-buyer, all sessions minus one."
  - name: be_backs_per_purchase
    expr: SUM(source.be_backs) / NULLIF(SUM(source.purchased), 0)
    display_name: "Be-backs per purchase"
    comment: "Be-backs divided by purchases."
  - name: people
    expr: COUNT(DISTINCT source.person_id)
    display_name: "People"
    synonyms: ["distinct people", "unique visitors"]
    comment: "Distinct people. Not additive across groups."
$$;
