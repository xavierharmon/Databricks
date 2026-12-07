-- tix installment plans and closed sales for consumers. Governed by contract tix.semantic.mv_installments.
-- Source grain is ONE PRIMARY ORDER. A "closed sale" is an order whose net captured payments reached 80 percent of its total
-- (see the catalog page "Closed sale"). closed_ever never un-closes; closed_now reflects refunds and chargebacks.
CREATE OR REPLACE VIEW {{catalog}}.semantic.mv_installments
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "tix orders and installment plans. Source grain is one primary order. A closed sale has net captured payments of at least 80 percent of the order total, by amount. Closed-ever never un-closes; closed-now reflects refunds."
source: {{catalog}}.gold.tix_fact_order_payment_status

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
    comment: "Kind of sale on the order. This view covers primary orders only, so it is always primary."
  - name: plan_length
    expr: source.num_payments
    display_name: "Plan length"
    synonyms: ["number of payments", "installments"]
    comment: "Number of installment payments on the order."
  - name: order_month
    expr: DATE_TRUNC('MONTH', source.order_ts)
    display_name: "Order month"
    synonyms: ["month"]
    comment: "Month the order was placed."
  - name: event_category
    expr: event.event_category
    display_name: "Event category"
    synonyms: ["category"]
    comment: "Category of the event ordered."
  - name: sport
    expr: event.sport
    display_name: "Sport"
    comment: "Sport of the event ordered."

measures:
  - name: orders
    expr: COUNT(1)
    display_name: "Orders"
    comment: "Number of primary orders."
  - name: plan_orders
    expr: SUM(source.is_plan)
    display_name: "Plan orders"
    synonyms: ["installment orders"]
    comment: "Orders paid in installments."
  - name: order_value
    expr: SUM(source.total_amount)
    display_name: "Order value"
    synonyms: ["order total"]
    comment: "Sum of order totals."
  - name: net_paid
    expr: SUM(source.net_paid)
    display_name: "Net paid"
    synonyms: ["net captured payments"]
    comment: "Net captured payments: captures minus refunds and chargebacks."
  - name: closed_ever
    expr: SUM(source.closed_ever)
    display_name: "Closed sales (ever)"
    synonyms: ["closed sales", "closed orders"]
    comment: "Orders whose net payments have ever reached 80 percent of the total."
  - name: closed_now
    expr: SUM(source.closed_now)
    display_name: "Closed sales (now)"
    comment: "Orders whose net payments currently meet 80 percent of the total."
  - name: closed_rate_ever
    expr: SUM(source.closed_ever) / NULLIF(COUNT(1), 0)
    display_name: "Closed rate (ever)"
    synonyms: ["close rate"]
    comment: "Closed-ever orders divided by all orders."
$$;
