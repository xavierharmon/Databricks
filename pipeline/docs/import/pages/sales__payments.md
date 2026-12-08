> Source document for a Genie Code bulk import into the domain "Sales and Ticketing > Payments and Plans". 2 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Closed sale

Synonyms: closed order
Description: An order whose net captured payments have reached 80 percent of its total.
Owner: sales_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_installments`

## Definition
An order is closed when net captured money (captures minus refunds and chargebacks) is at least 80 percent of the order total. The test is by amount, in whole cents, not by counting payments.

## Payments needed to close
| Plan length | Payments needed |
| --- | --- |
| 5 | 4 |
| 6 | 5 |
| 7 | 6 |
| 8 | 7 |
| 9 | 8 |
| 10 | 8 |

## First closed versus closed now
First-closed is the time the threshold was first reached and is never erased. Closed-now says whether net payments still meet it after refunds.

# Payment plan

Synonyms: none
Description: An order paid in 5 to 10 equal installments.
Owner: sales_ops
Related assets: table `pipeline_mlb_dev.silver.tix_order_plan`

## Definition
A plan splits the order total into equal payments; the last payment absorbs any leftover cents. Payments are due at a fixed interval, and a failed payment can be retried once.
