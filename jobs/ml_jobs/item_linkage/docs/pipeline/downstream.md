# Final `item_id`: dbt `int_applicative__offer_item_id`

For each offer, the first rule that applies sets the `item_id`:

| # | Rule | `item_id` |
|---|---|---|
| 1 | the backend attached a product (`offer_product_id`) | `product-<offer_product_id>` |
| 2 | the offer is in an event series | `event-<event_series_id>` |
| 3 | the offer has a row in `item_offer_mapping` | the mapping's `item_id` |
| 4 | otherwise | `offer-<offer_id>` |

The result reaches `global_offer.item_id`. The next run of the linkage DAG reads it from there.

The mapping has one row per offer, so dbt reads the link as is. Before, an offer could have several mapping rows, and
the `qualify` in that model kept one of them arbitrarily, before its `max(item_id)`.
