# Evaluation

Part of the [item linkage flow](../linkage_flow.md). Python domain `evaluation` (`cli/evaluation.py`,
`src/evaluation/`, see its [README](../../src/evaluation/README.md)). Everything is logged to the MLflow run of the
DAG run (see [tracking.md](tracking.md)).

| Command | DAG task | What it measures |
|---|---|---|
| `evaluation coverage` | `evaluate_product_linkage`, `evaluate_offer_linkage` | share of candidates each workflow links |
| `evaluation identifier-reference` | `evaluate_identifier_reference` | ML links against the identifier links of the same run |

## 1. Workflow metrics

`<type>` = `product` or `offer`.

| Metric | Step | Meaning |
|---|---|---|
| `<type>_sources_count`, `<type>_candidates_count` | `matching link` | inputs of the workflow |
| `<type>_linked_offers_count` | `matching link` | distinct candidates with at least one link |
| `<type>_linked_pairs_count` | `matching link` | links; higher than linked offers when there are ties |
| `<type>_tied_offers_count` | `matching link` | candidates linked to several items with the same best score |
| `<type>_coverage_pct` | `evaluation coverage` | linked candidates / candidates |
| `<type>_tied_offers_pct` | `evaluation coverage` | tied candidates / linked candidates |
| `<type>_booking_coverage_pct` | `evaluation coverage` | bookings of linked candidates / bookings of all candidates |

`evaluation coverage` also logs, under `plots/<type>/`, the evaluation PDFs and `subcategory_metrics_<type>.csv` with the
same rates per subcategory.

Reading notes:
- Since preserved offers are not candidates, `product_candidates_count` and `product_coverage_pct` only cover offers
  that are matched again in this run.
- In the offer workflow, each candidate also matches itself (see [matching.md](matching.md#4-offer-workflow)):
  `offer_linked_offers_count` is close to the number of candidates, and `offer_tied_offers_count` is roughly the
  number of clustered offers. `offer_coverage_pct`, computed after clustering, is the share of clustered candidates.

## 2. Evaluation against the identifier links

`evaluation identifier-reference` (logic in `src/evaluation/identifier_reference.py`) uses the identifier links of the
same run as an independent reference: an offer whose EAN is the EAN of a backend product should be linked to that
product. It runs on the VM after both ML workflows, reading the export of `sandbox.linked_identifier`
(see [identifier.md](identifier.md)).

### Product workflow

Each reference pair (offer, product), for offers that were product-workflow candidates, gets one outcome, checked in
this order:

| Outcome | Meaning |
|---|---|
| `hit` | ML linked the same product |
| `not_in_sources` | the product is not among the ML sources (it has no offer attached by the backend), so ML cannot find it |
| `not_retrieved` | the vector search did not return the product |
| `edition_conflict` | both editions are known and differ |
| `below_threshold` | Jaro-Winkler on `oeuvre` is below the product threshold |
| `other_product` | ML linked another product |
| `unexplained` | retrieved and above the threshold, but not linked; expected to stay near 0 |

The metrics are logged twice, for field identifiers (`ref_field_product_*`) and description identifiers
(`ref_description_product_*`):

| Metric | Meaning |
|---|---|
| `…_recall` | hits / reference pairs in scope |
| `…_precision` | hits / reference offers that ML linked to a product |
| `…_<outcome>_pct` | share of reference pairs per outcome |
| `…_pairs_count` | reference pairs in scope |
| `…_out_of_scope_count` | reference offers that were not product-workflow candidates |

### Offer clustering

Two offer-workflow candidates with the same identifier should be in the same ML cluster:

| Metric | Meaning |
|---|---|
| `ref_cluster_pair_recall` | same-identifier pairs that ML put in the same cluster / same-identifier pairs |
| `ref_cluster_mixed_ean_pct` | ML clusters whose offers with an identifier carry several identifiers |
| `ref_cluster_pairs_count`, `ref_cluster_evaluated_clusters_count` | the counts behind them |

A mixed cluster is not always an error: different formats of the same work have different EANs.

### Artifacts and scope

- **Artifacts** (`identifier_reference/`): `product_<source>_by_subcategory.csv` (outcomes, recall and precision per
  subcategory) and `product_<source>_disagreements_sample.csv` (up to 200 `other_product` and `below_threshold` pairs,
  always the same ones for the same data, with both names), where `<source>` is `field` or `description`.
- **`ref_evaluated`** is 1 when the evaluation ran, and 0 when the run has no identifier link
  (`identifier_linkage=off`).
- **Scope by mode.** In `shadow`, identifier offers are also ML candidates, so every reference pair can be evaluated.
  In `live`, they skip the product workflow, so the product reference pairs are out of scope; they still join the
  offer workflow as anchors, so the `ref_cluster_*` metrics remain meaningful.
- **Offer workflow in `live`.** The anchors count as offer-workflow candidates in `offer_candidates_count` and
  `offer_coverage_pct`.
- **Caveat.** The reference is not perfect: an offer can carry the EAN of another edition or of another product. Read
  a low precision together with the disagreement sample before concluding that ML is wrong. Another edition of the
  right work also counts as `other_product`.

## 3. Before switching `identifier_linkage` to `live`

1. **Agreement:** in the [shadow comparison](identifier.md#4-shadow-comparison) and in `ref_field_product_precision`,
   ML and the identifier agree on most offers that both link.
2. **Disagreements:** a review of `product_field_disagreements_sample.csv` shows that the identifier is right in most
   `other_product` cases.
3. **Gain:** the shadow comparison rows with `mapping_method = 'none'` give the product links that only the
   identifier finds.
4. **After the switch:** in `linkage_run_metrics` (see [tracking.md](tracking.md)), the `identifier_*` and
   `ean_group` methods appear, and the `product_linkage` and `offer_clustering` counts drop by about as much.
   `changed_offers` goes back to its usual level from the next run.
