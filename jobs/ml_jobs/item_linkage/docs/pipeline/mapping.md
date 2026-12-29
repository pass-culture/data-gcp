# Mapping

`build_mapping.sql` writes `ml_linkage_<env>.item_offer_mapping` with **one row per offer**.

| Column | Content |
|---|---|
| `offer_id` | raw offer id (STRING, no prefix) |
| `item_id` | `product-<product_id>` or `item_cluster_o<offer_id>` |
| `link_method` | the heuristic that made the link |
| `linked_at` | date the offer was first linked to this `item_id` |
| `has_product_tie` | the offer was matched to several products with the same score: its `item_id` was picked by the tie-break |

Rows come from the preserved links and one branch per entry of the DAG's `LINKAGE_WORKFLOWS`, each reading `sandbox.linked_<workflow>` with the workflow's `priority`. When an offer appears in more than one, the lowest `link_priority` wins. Priority 0 is
a safety net: preserved offers are not candidates, so in practice they never appear in this run's links.

Each branch has one row per offer: product ties are resolved by `resolve_product_ties` (`src/identity/ids.py`, see
[Product workflow](workflows/product.md)), and an offer is in one cluster only. Tied offers carry `has_product_tie = true`,
so that a change to the tie-break rule can be applied to them only (see [Params](../operations.md#params)).

| Branch | `link_method` | `link_priority` | `linked_at` | `has_product_tie` |
|---|---|---|---|---|
| `tmp.<ts>_preserved_links` | unchanged | 0 | unchanged | unchanged |
| `sandbox.linked_product` | `product_linkage` | 1 | previous `linked_at` if the `item_id` is unchanged, else run date | from `linked_product` (set by `assign_ids`) |
| `sandbox.linked_offer_cluster` | `offer_clustering` | 2 | previous `linked_at` if the `item_id` is unchanged, else run date | `false` |

The **run date** is the day the run is for, not the wall clock: `max(logical_date, data_interval_end)`. A scheduled
run's `logical_date` is the start of its interval (the previous Wednesday), so it gets `data_interval_end`; a manual
run gets `logical_date`, its trigger time. A retry or a cleared task writes the same date
([Decisions](../design/decisions.md#linked_at-and-the-run-date)).

**Worked examples.** One offer, `offer_id = 42`, as it goes through `build_mapping.sql`. "Previous mapping" is
`item_offer_mapping` before this run overwrites it; the run date is 2026-12-23.

| # | Previous mapping | This run's rows for offer 42 | Mapping written | Why |
|---|---|---|---|---|
| 1 | none | `linked_product`: `product-7`, no tie | `product-7`, `product_linkage`, 2026-12-23, `false` | new link: run date |
| 2 | `product-7`, `product_linkage`, 2026-11-04, `false` | preserved: same row | `product-7`, `product_linkage`, 2026-11-04, `false` | priority 0, copied unchanged |
| 3 | `product-7`, 2026-11-04 (not preserved, e.g. `[]`) | `linked_product`: `product-7` | `product-7`, `product_linkage`, 2026-11-04, `false` | recomputed, same `item_id`: date kept |
| 4 | `product-7`, 2026-11-04 (not preserved) | `linked_product`: `product-9` | `product-9`, `product_linkage`, 2026-12-23, `false` | recomputed, new `item_id`: run date |
| 5 | `product-7`, 2026-11-04, `has_product_tie = true` (not preserved, e.g. `[]`) | `linked_product`: tie `product-7` / `product-5`, previous kept | `product-7`, `product_linkage`, 2026-11-04, `true` | tie-break keeps the previous `item_id`, so the date is kept |
| 6 | same as 5, run with `recompute_product_ties=true` | not preserved; tie resolved to the oldest | `product-5`, 2026-12-23, `true` | previous `item_id` ignored |
| 7 | `item_cluster_o40`, `offer_clustering`, 2026-10-07 | `linked_offer_cluster`: `item_cluster_o40` | `item_cluster_o40`, `offer_clustering`, 2026-10-07, `false` | clusters always recomputed; same anchor: date kept |
| 8 | `product-7` (not preserved) | none: unmatched, in no cluster | no row | dbt falls back to `offer-42` |
| 9 | legacy row: `product-7`, no `link_method`, no `linked_at` | `linked_product`: `product-7` | `product-7`, `product_linkage`, 2026-12-23, `false` | first run after deploy: nothing preserved, no date to keep |

The previous mapping is read before the table is overwritten, for `linked_at`. Rows written before
`linked_at` existed have no date: their first recompute sets the run date. They have no `has_product_tie` either, so
`recompute_product_ties` skips them until their first recompute.

The table is fully rewritten at each run (`WRITE_TRUNCATE`), and each run writes the complete set of links: new links,
plus the links that were carried over.

### Recomputed links and carried-over links

The DAG param `preserved_link_methods` lists the heuristics whose links a run keeps instead of recomputing. The default is
`["product_linkage"]`: a product link, once made, is kept from run to run, and clusters are recomputed at every run.
Pass `[]` to recompute the product links as well.

- **Recomputed** (every method not in `preserved_link_methods`): their offers go back into the candidates pool as
  `offer-<offer_id>` and are matched again. If nothing about the offer or its match has changed, it gets the same
  `item_id` as before. The result is idempotent, and a link that is no longer valid can be corrected.
- **Preserved** (methods in `preserved_link_methods`): their offers are not candidates. Their previous row is copied unchanged,
  including `linked_at`. A preserved link is dropped, and its offer relinked, when the offer or the product is no
  longer valid (see [Preserved links](inputs.md#preserved-links-linkage_preserved_linkssql)). The match itself is not re-checked,
  so a wrong link, or one whose offer was renamed, stays until a run with `preserved_link_methods=[]`. Run one after
  any change to the product matching, and from time to time.
- **Only `product_linkage` can be preserved.** The param accepts only the values in `PRESERVABLE_LINK_METHODS`
  (DAG `orchestration/dags/jobs/ml/link_items.py`), and Airflow rejects any other value when the run is triggered.
  `offer_clustering` is deliberately not in that list: the offer workflow only compares candidates with each other, so offers left out of
  the pool could not take in new copies of the same work, and duplicate clusters would build up. Preserving
  `product_linkage` is safe, because new copies are still matched against the backend products
  ([Decisions](../design/decisions.md#offer_clustering-is-not-preservable)).

```mermaid
flowchart TD
    A["Offer: no backend product, not an event"] --> K{"Previous link_method<br/>in preserved_link_methods?"}
    K -- "yes, offer and product still valid" --> R0["previous row kept<br/>same item_id, link_method, linked_at"]
    K -- "no / never linked" --> C["candidate as offer-&lt;offer_id&gt;"]
    C --> D{"Synchro subcategory and<br/>matched to a product?"}
    D -- yes --> R1["product-&lt;product_id&gt;<br/>product_linkage"]
    D -- no --> E{"In a cluster of ≥ 2 offers?"}
    E -- yes --> R2["item_cluster_o&lt;offer_id&gt;<br/>offer_clustering"]
    E -- no --> R3["no mapping row"]
```
