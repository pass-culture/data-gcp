# Limitations

- **Two runs on the same inputs do not give the same links.** Retrieval uses an approximate (IVF-PQ) LanceDB index,
  retrained on every run by a random k-means, and the `distance_upper_bound` applies to approximate distances. LanceDB
  exposes no seed. In stg on 2026-12-30, of the 152,619 product links of one run, 134,712 (88 %) were identical in
  a second run on the same inputs; of its 85,745 clustered offers, 50,632 (59 %). So:
  - `item_id`s can change from one week to the next with no change in the catalogue;
  - comparing two full runs cannot show that a code change keeps the results: freeze the retrieval instead (replay
    `match`, `cluster` and `assign_ids` on one run's `retrieval/` pairs).

  Options to make it reproducible (exact search, seeded centroids, e-means in lance ≥ 16):
  [implementation plan](design/implementation_plan.md#aparté--retrieval-reproductible).
- **Recomputing with `[]` leans toward the current link.** A candidate's embedding is its current item's embedding (for
  an offer linked to `product-P`, the embedding of `product-P`), so the nearest-neighbour search finds the current
  product first. Only the Jaro-Winkler check on the oeuvre can undo a wrong link. There is no embedding per offer to
  use instead.
- **A cluster with no embedding yet loses its members for one run.** Embeddings are computed by the item embedding
  DAG. A member of an `item_cluster_*` that has no embedding row yet is dropped from the candidates pool, so it has no
  link in this run's mapping and goes back to `offer-<offer_id>`. It is a candidate again on the next run.
  This is not marginal: in stg on 2026-12-30, right after a run, 564k of the 585k clustered offers had no
  embedding for their cluster id. A run started before the embeddings catch up loses most clusters.
- **A product link that is not preserved can be lost the same way.** When a product link is recomputed
  (`preserved_link_methods=[]`, `recompute_product_ties=true`, or a product that is no longer a source), the candidate
  is joined to the embedding of its current `product-<product_id>`. If that product has no embedding row, the offer
  is dropped from the pool, has no link in this run's mapping and goes back to `offer-<offer_id>`. It is a candidate
  again on a later run, once its `offer-<offer_id>` item has an embedding.
- **Preserved links are not matched again.** Only the offer and the product are checked. A renamed offer keeps its
  product until a run with `preserved_link_methods=[]`.
- **Preserved links never move to a better product.** A new backend product that would match an offer better does
  not take it over while the link is preserved.
