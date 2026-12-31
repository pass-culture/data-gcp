# Offer workflow

The offer workflow groups candidates that have no product into clusters: a clustered offer takes the
`item_cluster_o<offer_id>` of its cluster. Its settings are in
[`configs/workflows/offer_cluster.yaml`](../../../configs/workflows/offer_cluster.yaml). It runs after the
[product workflow](product.md), with the same modules plus `cluster`:

```mermaid
flowchart TD
    IN[("candidates_clean · product/unmatched")] --> SEL["select<br/>exclude product subcategories<br/>+ product unmatched"]
    SEL -->|"offer_cluster/candidates<br/>(also the targets)"| RET["retrieve<br/>index candidates · ANN search"]
    RET -->|"offer_cluster/retrieval"| MAT["match<br/>score · edition guard · best match"]
    MAT -->|"offer_cluster/matches"| CL["cluster<br/>connected components · min_edges"]
    CL -->|"offer_cluster/clusters"| AID["assign_ids<br/>item_cluster_o&lt;smallest offer_id&gt;"]
    AID -->|"offer_cluster/links"| BQ[("sandbox.linked_offer_cluster<br/>loaded by the DAG")]
    AID -->|"offer_cluster/assigned"| EV["evaluate"]
```

`match` and `evaluate` also read `offer_cluster/candidates`. `match` writes `offer_cluster/unmatched`, which no workflow
reads yet.

| Step | Module | What it does |
|---|---|---|
| `select` | `src/workflows/select.py` | selects the candidates (`src/candidates/offers.py`) |
| `retrieve` | `src/workflows/retrieve.py` | indexes these candidates, then searches the neighbours of each one among them |
| `match` | `src/workflows/match.py` | scores each pair and keeps the best ones per candidate |
| `cluster` | `src/workflows/cluster.py` | builds the graph and its connected components |
| `assign_ids` | `src/workflows/assign_ids.py` | gives each component its cluster id and writes the links |
| `evaluate` | `src/workflows/evaluate.py` | logs counts and plots to MLflow |

1. **Scope** (`candidates`): candidates **outside** the subcategories of the product workflow
   (`exclude_subcategories_of: product`), plus the candidates the product workflow did not match
   (`from_unmatched_of: product`).
2. **Index** (`targets.type: self`): these candidates themselves go into the LanceDB index.
3. **Retrieval:** each candidate is compared with the other candidates, with the `retrieval` settings of this YAML.
4. **Matching:** a pair matches with the `matching` settings of this YAML (a stricter title threshold than the product
   workflow). The edition guard and the best-score rule apply as in the product workflow. There is no tie-break: every
   matched pair is an edge of the graph.
5. **Clustering** (`clustering`, `src/clustering/graph.py`, run by `cluster`):
   - **Graph:** the matched pairs are the edges of a graph, and each connected component becomes a cluster.
   - **Kept:** only components with at least `clustering.min_edges` matched pairs, self-pairs included; the
     self-pairs are then removed (see [Decisions](../../design/decisions.md#clusteringmin_edges-counts-matched-pairs)).
6. **Ids** (`identity.id_from: anchor`, `assign_cluster_ids` in `src/identity/ids.py`, run by `assign_ids`): a
   cluster's id is `item_cluster_o<offer_id>`, where `<offer_id>` is its smallest numeric offer id. The id stays the
   same while that offer is in the cluster: when newer offers join, the oldest offer is still the anchor; when
   clusters merge, the oldest anchor wins. `identity.id_prefix` documents the format; it never changes.
7. **Outputs:** `<run>/offer_cluster/links/` (one row per (offer, cluster), loaded into
   `sandbox.linked_offer_cluster`), `<run>/offer_cluster/assigned/` for `evaluate`, and the `*_offer_cluster_count`
   count metrics and evaluation plots in MLflow.

Shared settings (vector dimension, ANN knobs): [product workflow](product.md#settings).
