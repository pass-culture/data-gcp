# Mapping

Part of the [item linkage flow](../linkage_flow.md). Turns the links of every method into one row per offer, then dbt
turns that row into the offer's `item_id`. Runs in BigQuery: the DAG task `export_item_mapping` runs
`build_mapping.sql`, and dbt `int_applicative__offer_item_id` reads the result.

## 1. `item_offer_mapping`: `build_mapping.sql`

Writes `ml_linkage_<env>.item_offer_mapping` with **one row per offer**.

| Column | Content |
|---|---|
| `offer_id` | raw offer id (STRING, no prefix) |
| `item_id` | `product-<product_id>`, `ean-<ean13>` or `item_cluster_o<offer_id>` |
| `link_method` | the heuristic that made the link |
| `linked_at` | date of the run that made the link |

When an offer appears in more than one branch, the lowest `link_priority` wins. Remaining ties (several rows of the
same branch, i.e. tied products of the product workflow) are broken on the highest `item_id`, in string order.

| `link_priority` | Branch | `link_method` | `linked_at` |
|---|---|---|---|
| 1 | `sandbox.linked_identifier` (`live` only) | `identifier_field` | run date |
| 2 | `sandbox.linked_identifier` (`live` only) | `identifier_description` | run date |
| 3 | `sandbox.linked_identifier` (`live` only) | `ean_group` | run date |
| 4 | `sandbox.linked_offer` × `sandbox.linked_identifier` (`live` only) | `identifier_cluster` | run date |
| 5 | previous mapping rows whose `link_method` is in `preserved_link_methods` | unchanged | unchanged |
| 6 | `sandbox.linked_product` | `product_linkage` | run date |
| 7 | `sandbox.linked_offer` | `offer_clustering` | run date |

An identifier link therefore also replaces a preserved product-matching link. The table is fully rewritten at each run
(`WRITE_TRUNCATE`), and each run writes the complete set of links: new links, plus the links that were carried over.

### Identifier clusters

In `live`, offers with an identifier link join the offer workflow as anchors (see [inputs.md](inputs.md)), so an ML
cluster can hold both identified offers and offers without identifier. `build_mapping.sql` then:
1. finds, for each cluster of `sandbox.linked_offer`, the identifier items of its identified offers;
2. keeps the clusters where they are **all the same** item (`product-*` or `ean-*`);
3. gives that item to the cluster's offers **without** an identifier link, with `link_method` `identifier_cluster`.

| Cluster | Identified offers | Others |
|---|---|---|
| no identified offer | — | `offer_clustering`, cluster id |
| identified offers, one item | their identifier link | **`identifier_cluster`**, that item |
| identified offers, several items | their identifier links | `offer_clustering`, cluster id: the cluster is ambiguous, nothing is propagated |

This keeps a work in one item when only some of its copies carry an EAN. The match behind it is the offer workflow's,
which in practice requires an identical cleaned title (see [matching.md](matching.md#4-offer-workflow)).
`identifier_cluster` is recomputed at every run and cannot be preserved. On prod data, about 80k offers get it.

`prepare_linkage_tables` creates the table and its `link_method` / `linked_at` columns if they are missing, and
snapshots it into `item_offer_mapping_previous` before the run rewrites it (used by [tracking](tracking.md) and as a
one-step rollback).

## 2. Recomputed links and carried-over links

The DAG param `preserved_link_methods` lists the heuristics whose links a run keeps instead of recomputing. The default
is `["product_linkage"]`: a product-matching link, once made, is kept from run to run, and clusters are recomputed at
every run. Pass `[]` to recompute the product-matching links as well.

- **Recomputed** (every method not in `preserved_link_methods`): their offers go back into the candidates pool as
  `offer-<offer_id>` and are matched again. If nothing about the offer or its match has changed, it gets the same
  `item_id` as before. The result is idempotent, and a link that is no longer valid can be corrected.
- **Preserved** (methods in `preserved_link_methods`): their offers are not candidates. Their previous row is copied
  unchanged, including `linked_at`. A preserved link is not re-checked, so a wrong link, or one whose offer was
  renamed, stays until a run with `preserved_link_methods=[]`. Run one after any change to the product matching, and
  from time to time.
- **Only `product_linkage` can be preserved.** The param accepts only the values in `PRESERVABLE_LINK_METHODS`
  (DAG `orchestration/dags/jobs/ml/link_items.py`), and Airflow rejects any other value when the run is
  triggered.
  - `offer_clustering` is deliberately not in that list: the offer workflow only compares candidates with each other,
    so offers left out of the pool could not take in new copies of the same work, and duplicate clusters would build
    up.
  - The identifier methods are not in it either: `link_identifier` recomputes them at every run.
  - Preserving `product_linkage` is safe, because new copies are still matched against the backend products.

## 3. Decision per offer

```mermaid
flowchart TD
    A["Offer: no backend product, not an event"] --> I{"live and an identifier link<br/>in linked_identifier?"}
    I -- "yes: product match" --> RI1["product-&lt;product_id&gt;<br/>identifier_field / identifier_description"]
    I -- "yes: no product" --> RI2["ean-&lt;ean13&gt;<br/>ean_group"]
    I -- no --> K{"Previous link_method<br/>in preserved_link_methods?"}
    K -- yes --> R0["previous row kept<br/>same item_id, link_method, linked_at"]
    K -- "no / never linked" --> C["candidate as offer-&lt;offer_id&gt;"]
    C --> D{"Synchro subcategory and<br/>matched to a product?"}
    D -- yes --> R1["product-&lt;product_id&gt;<br/>product_linkage"]
    D -- no --> E{"In a cluster of ≥ 2 offers?"}
    E -- yes --> F{"live, and the cluster's identified offers<br/>all have the same item?"}
    F -- yes --> R4["that item<br/>identifier_cluster"]
    F -- no --> R2["item_cluster_o&lt;offer_id&gt;<br/>offer_clustering"]
    E -- no --> R3["no mapping row"]
```

In `live`, an identified offer (first two outcomes) also joins the offer workflow as an anchor: its own row stays its
identifier link, but it lets the offers clustered with it reach the `identifier_cluster` outcome.

## 4. Final `item_id`: dbt `int_applicative__offer_item_id`

For each offer, the first rule that applies sets the `item_id`:

| # | Rule | `item_id` |
|---|---|---|
| 1 | the backend attached a product (`offer_product_id`) | `product-<offer_product_id>` |
| 2 | the offer is in an event series | `event-<event_series_id>` |
| 3 | the offer has a row in `item_offer_mapping` | the mapping's `item_id` |
| 4 | otherwise | `offer-<offer_id>` |

The result reaches `global_offer.item_id`. The next run of the linkage DAG reads it from there. Links made by the
item linkage are never written to the backend: `offer_product_id` keeps reflecting the backend's own links only.
