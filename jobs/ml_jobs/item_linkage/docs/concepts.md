# Concepts

Item linkage groups offers that sell the same work into one **item**, identified by `item_id`. An offer is linked in
one of two ways:
- to an existing **backend product**: the offer gets that product's item;
- to **other offers** with no product: together they form a cluster item.

The flow runs weekly in the Airflow DAG `link_items`. It reads offers from BigQuery, runs the matching job on a GCE VM,
and writes `ml_linkage_<env>.item_offer_mapping`. dbt reads that table to set `item_id` on every offer.

## Mental Model

> **In one sentence:** for every catalog offer, find the ones that are really the *item* and give them one shared `item_id`, anchoring to a canonical product when one exists, otherwise minting a synthetic cluster.

The job collapses thousands of duplicate offers into shared "items".
It runs on GCE (n1-standard-32 in prod), is tracked in MLflow (`item_linkage_v2.0`), and produces `item_offer_mapping`.

### The core idea — three moves: recall, then precision, then identity

1. **Recall with vector retrieval.** ANN search narrows the whole catalog to a few plausible neighbors, hard-filtered to the same `edition` + `subcategory`, and bounded by a cosine-distance ceiling (`retrieval.distance_upper_bound` in `configs/workflows/<name>.yaml`). It only shortlists.
2. **Precision with fuzzy string matching.** Jaro-Winkler on the cleaned title (`oeuvre`) decides the link. This is the real gate a neighbor is only linked if titles are near-identical (similarity above the `matching.features` threshold of the workflow).
3. **Assembling with graph clustering.** Pairwise links become graph edges; connected components give transitive groups a single shared id (offers only).

### The output vocabulary: every `item_id` is one of three things

Priority chain in `int_applicative__offer_item_id`: we prioritize linking an offer to a catalog product **"product-"** first (products are created in the backend). If we cannot find a predetermined **product-** then we try to create a cluster **item-cluster-"** containing multiple offers. these offers will have an item-id = "item_cluster_*" (in the v1 these cluster were named "link-"). If the previous two attempts failed, then the item-id is equal to the offer-id as a standalone offer **"offer-"**.

| item_id | When | Creation | Stable? |
|---|---|---|---|
| `product-*` | The offer is attached to a canonical catalog product. | imported from backend canonical products | **Yes** — canonical id |
| `item_cluster_*` | No product, but the ML job matched it to other offers. | Inferred — semantic + fuzzy + graph. | **Mostly** — keyed on the cluster's oldest offer * |
| `offer-*` | No product and no match — a singleton. | None — one offer, one item. | **Yes** — the offer id |

> \* Clusters are recomputed from scratch at every run, but their id is deterministic: `item_cluster_o<anchor>`, where the anchor is the smallest (oldest) offer_id in the cluster (see `assign_cluster_id` in `src/identity/ids.py`). As a result:
> - when new offers join a cluster, the id is kept (new offers have higher offer_ids);
> - when two clusters merge, the older anchor's id wins;
> - when a cluster splits, the part that holds the anchor keeps the id and the other part gets its own;
> - the id changes only if the anchor offer leaves the cluster (e.g. it gets linked to a `product-*`, or is no longer a candidate).
>
> The `o` marker keeps these ids distinct from the legacy positional ids `item_cluster_<N>`, which were renumbered at every run.

## Identifiers

### `item_id` formats

| Format | Meaning | Set by |
|---|---|---|
| `product-<product_id>` | the offer belongs to a backend product's item | dbt: from the backend `offer_product_id`, or from the mapping (product linkage) |
| `event-<event_series_id>` | the offer belongs to an event series | dbt |
| `item_cluster_o<offer_id>` | the offer belongs to a cluster of offers. `<offer_id>` is the smallest numeric offer id in the cluster | `assign_cluster_id` (`src/identity/ids.py`), through the mapping |
| `offer-<offer_id>` | the offer is not linked: it is its own item | dbt fallback |

The prefix gives the **target** of the link. The heuristic that made it is in `link_method` (see
[Mapping](pipeline/mapping.md)).

### Ids along the pipeline

| Table | Id columns | Format |
|---|---|---|
| `tmp.<ts>_input_sources_table` | `item_id` | `product-<product_id>` |
| `tmp.<ts>_input_candidates_data` | `item_id` | always `offer-<offer_id>` |
| `tmp.<ts>_preserved_links` | `offer_id`, `item_id` | same as `item_offer_mapping` |
| `<run>/<workflow>/matches` (GCS) | `item_id_candidate` → `item_id_synchro` | `offer-<offer_id>` → `product-<product_id>` or `offer-<offer_id>` |
| `sandbox.linked_<workflow>` | `offer_id`, `item_id` | raw offer id → `product-<product_id>` (product) or `item_cluster_o<offer_id>` (offer_cluster) |
| `ml_linkage.item_offer_mapping` | `offer_id`, `item_id` | raw offer id (STRING, no prefix), `product-*` or `item_cluster_o*` |
