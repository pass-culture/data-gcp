# Inputs

### Sources (truth): `linkage_item_sources_data.sql`

- **Rows:** offers from `global_offer` with `offer_product_id is not null`, keeping one offer per `product-*` item (the
  one with the highest `performer` in sort order).
- **Embedding:** the item's offer-name embedding (128 dimensions), from `all_items_offer_names_128`. The inner join
  drops items that have no embedding.
- **Columns:** `item_id`, `embedding`, `offer_name`, `offer_description`, `performer`, `offer_subcategory_id`.

### Candidates: `linkage_item_candidates_data.sql`

An offer from `global_offer` is a candidate when all of these hold:
- it has **no backend product**: `offer_product_id is null`;
- it is **not in an event series**: `item_id not like 'event-%'`;
- it is **not in this run's preserved links** (`tmp.<ts>_preserved_links`, see below). With the default
  (`["product_linkage"]`), offers still validly linked to a product keep their link and are not candidates; clustered
  offers are candidates again.

Every candidate is sent as `offer-<offer_id>`, whatever its current `item_id`. The embedding is joined on the
offer's **current** `item_id`, and candidates without an embedding are dropped. An offer already linked therefore
starts its search from its current item's embedding (see [Limitations](../limitations.md)). That current `item_id` is also
sent as `previous_item_id`, for the product tie-break. The `booking_count` column (from `global_booking`) is only used
for evaluation.

### Preserved links: `linkage_preserved_links.sql`

The task `import_preserved_links` runs first and writes the links this run keeps to `tmp.<ts>_preserved_links`. A row
of the previous `item_offer_mapping` is kept when all of these hold:
- its `link_method` is in the DAG param `preserved_link_methods`;
- its offer is still in `global_offer`, with no backend product and not in an event series;
- its `item_id` is still a `product-*` item with a backend product in `global_offer`. This is **deliberately looser**
  than the product workflow's sources, which also need an embedding (`linkage_item_sources_data.sql`,
  `src/preprocessing/catalog.py`) and a synchro subcategory (`targets.subcategories` of `configs/workflows/product.yaml`). A preserved link must
  survive a lagging item embedding DAG: if it were dropped, its offer would be joined to that same missing embedding
  as a candidate, would leave the pool, and would lose its link for a run
  ([Decisions](../design/decisions.md#preserved-links-are-checked-more-loosely-than-the-sources)). Neither the offer's nor the product's subcategory is checked either;
- when the DAG param `recompute_product_ties` is true: it is not flagged `has_product_tie`.

Any other previous link is dropped, and its offer goes back into the candidates pool in the same run. When the offer
now has a backend product, it is not a candidate either, and dbt gives it its own product.

The candidates query and `build_mapping.sql` both read this table instead of checking the previous mapping on their
own. `global_offer` can be rebuilt by dbt during the hours a run takes, and two separate checks could leave an offer
neither a candidate nor carried over, so it would lose its link for one run.
