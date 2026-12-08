> Source document for a Genie Code bulk import into the domain "Sales and Ticketing > Ticket Ledger". 5 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Fee revenue

Synonyms: fees
Description: Buyer fee plus seller fee, earned on every sale type.
Owner: sales_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_sales`

## Definition
Fee revenue is the sum of buyer fees and seller fees across transfers. Fee rates depend on sale type, event category and date, so the rate in force on the sale date is used.

# Owned-inventory profit

Synonyms: buyback profit
Description: What the company earns by buying a ticket back and selling it again.
Owner: sales_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_sales`

## Definition
For each company resale, profit is the sale price minus the price paid in the most recent earlier buyback of the same ticket.

## Not included
Fees are counted separately in fee revenue.

# Sale type

Synonyms: none
Description: The four kinds of ticket transfer: primary, resale, buyback and company resale.
Owner: sales_ops
Related assets: table `pipeline_mlb_dev.gold.tix_fact_ticket_transfer`

| Sale type | Seller | Buyer |
| --- | --- | --- |
| primary | box office inventory | customer |
| resale | customer | customer |
| buyback | customer | the company |
| company resale | the company | customer |

A buyback creates owned inventory with a cost basis, the price the company paid.

# Ticket transfer

Synonyms: none
Description: One change of ownership of one ticket; the row of the ledger.
Owner: sales_ops
Related assets: table `pipeline_mlb_dev.gold.tix_fact_ticket_transfer`

## Definition
A transfer records a ticket moving from a seller to a buyer at a price, with the buyer fee, seller fee, total paid and seller payout.

## Why a ledger
A ticket can be sold many times, so ownership is never a column on the ticket. It is the buyer of the most recent transfer.

## Rules that must hold
- This transfer's seller is the previous transfer's buyer.
- Total paid equals price plus buyer fee; payout equals price minus seller fee.

# Total earnings

Synonyms: none
Description: Fee revenue plus owned-inventory profit.
Owner: sales_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_sales`

## Definition
Total earnings = fee revenue + owned-inventory profit. It deliberately excludes the ticket price on primary sales, which is not company revenue by default.
