# Inputs

Part of the [item linkage flow](../linkage_flow.md). The DAG tasks `import_sources` and `import_candidates` run these
queries in BigQuery (`orchestration/dags/dependencies/ml/linkage/sql/`), write them to `tmp_<env>`, and
`export_*_bq` copy them to GCS as parquet for the VM.

## Sources (truth): `linkage_item_sources_data.sql`

The items candidates can be linked to in the product workflow.

- **Rows:** offers from `global_offer` with `offer_product_id is not null`, keeping one offer per `product-*` item (the
  one with the highest `performer` in sort order).
- **Embedding:** the item's offer-name embedding (128 dimensions), from `all_items_offer_names_128`. The inner join
  drops items that have no embedding.
- **Columns:** `item_id`, `embedding`, `offer_name`, `offer_description`, `performer`, `offer_subcategory_id`.

## Candidates: `linkage_item_candidates_data.sql`

The offers this run links.

An offer from `global_offer` is a candidate when all of these hold:
- it has **no backend product**: `offer_product_id is null`;
- it is **not in an event series**: `item_id not like 'event-%'`;
- its link in the previous mapping is **not preserved**: it has no `link_method` (never linked), or its `link_method`
  is not in the DAG param `preserved_link_methods`. With the default (`["product_linkage"]`), offers linked to a
  product by ML keep their link and are not candidates; clustered offers are candidates again
  (see [mapping.md](mapping.md#2-recomputed-links-and-carried-over-links));
- when `identifier_linkage` is `live`, an offer with an identifier link in `sandbox.linked_identifier` stays a
  candidate, flagged `is_identifier_anchor`. Its item is decided by the identifier, so it skips the product workflow,
  but it joins the offer workflow as an anchor (see [identifier.md](identifier.md) and
  [mapping.md](mapping.md#identifier-clusters)). In `shadow` and `off` the flag is always false.

Every candidate is sent as `offer-<offer_id>`, whatever its current `item_id`. The embedding is joined on the
offer's current `item_id`, and candidates without an embedding are dropped. The `booking_count` column (from
`global_booking`) is only used for evaluation.

## Next

Both tables are cleaned by [preprocessing](preprocessing.md), then matched by [matching](matching.md).
