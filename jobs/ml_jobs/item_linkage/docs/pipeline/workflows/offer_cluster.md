# Offer workflow

The offer workflow groups candidates that have no product into clusters.

1. **Scope** (`src/preprocessing/tables.py`): candidates **outside** the synchro subcategories, plus the candidates
   the product workflow did not match.
2. **Index:** these candidates themselves go into a LanceDB index.
3. **Retrieval:** each candidate is compared with the other candidates, using the same filters as the product
   workflow (edition, subcategory, cosine distance ≤ 0.1).
4. **Matching:** a pair matches when Jaro-Winkler on `oeuvre` is ≥ 0.95. The edition guard and the best-score rule
   apply as in the product workflow. There is no tie-break: every matched pair is an edge of the graph.
5. **Clustering** (`src/clustering/graph.py`, cluster ids from `src/identity/ids.py`):
   - **Graph:** the matched pairs are the edges of a graph, and each connected component becomes a cluster.
   - **Id:** a cluster's id is `item_cluster_o<offer_id>`, where `<offer_id>` is its smallest numeric offer id. The id
     stays the same while that offer is in the cluster: when newer offers join, the oldest offer is still the anchor;
     when clusters merge, the oldest anchor wins.
   - **Kept:** only components with at least 2 offers. Self-pairs are removed.
6. **Outputs:** one row per (offer, cluster) in `sandbox.linked_offer`, and evaluation results in MLflow.

Thresholds and retrieval parameters: [product workflow](product.md#thresholds--parameters).
