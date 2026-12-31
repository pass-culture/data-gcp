# Product workflow

The product workflow links candidates to backend products: a linked offer takes the `product-<product_id>` of its
product. Its settings are in [`configs/workflows/product.yaml`](../../../configs/workflows/product.yaml); this page
names the keys and does not copy their values.

```mermaid
flowchart TD
    IN[("sources_clean · candidates_clean")] --> SEL["select"]
    SEL -->|"product/candidates · product/targets"| RET["retrieve<br/>index targets · ANN search"]
    RET -->|"product/retrieval"| MAT["match<br/>score · edition guard · best match"]
    MAT -->|"product/matches"| AID["assign_ids<br/>product tie-break"]
    AID -->|"product/links"| BQ[("sandbox.linked_product<br/>loaded by the DAG")]
    AID -->|"product/assigned"| EV["evaluate"]
    MAT -.->|"product/unmatched"| NEXT["offer_cluster select"]
```

Each arrow is the folder a step hands to the next, under the run folder `<run>` (`src/workflows/paths.py`).
`sources_clean` and `candidates_clean` are written by `preprocess` and shared by every workflow. Steps also read
earlier folders:

| Step | Also reads |
|---|---|
| `match` | `product/candidates`, `product/targets` |
| `assign_ids` | `product/candidates` (`previous_item_id`, for the tie-break) |
| `evaluate` | `product/candidates` |

`match`, `assign_ids` and `evaluate` log to MLflow.

| Step | Module | What it does |
|---|---|---|
| `select` | `src/workflows/select.py` | keeps the candidates in `candidates.subcategories` (`src/candidates/offers.py`) and the sources in `targets.subcategories` (`src/targets/products.py`) |
| `retrieve` | `src/workflows/retrieve.py` | indexes the targets, then searches the neighbours of each candidate |
| `match` | `src/workflows/match.py` | scores each pair and keeps the best one per candidate |
| `assign_ids` | `src/workflows/assign_ids.py` | resolves the ties and writes the links |
| `evaluate` | `src/workflows/evaluate.py` | logs counts and plots to MLflow |

1. **Scope** (`candidates`, `targets`): candidates and sources whose `offer_subcategory_id` is a synchro subcategory,
   i.e. a subcategory that has backend products.
2. **Index** (`src/retrieval/index.py`): the sources go into a LanceDB IVF-PQ index named after the workflow (cosine
   distance, `NUM_SUB_VECTORS` sub-vectors, `NUM_PARTITIONS` partitions: more in prod), with a scalar index on each
   `retrieval.filters` column.
3. **Retrieval** (`retrieval`, `src/retrieval/candidates.py`): for each candidate, the job looks for sources:
   - with the same value on every `retrieval.filters` column (`edition`: equal values, or both null);
   - within the cosine distance `retrieval.distance_upper_bound` (`N_PROBES`, `REFINE_FACTOR`, no cap on the number
     of neighbours).
4. **Matching** (`matching`, `src/matching/link.py`):
   - **Score:** each retrieved pair gets one score per `matching.features` entry (method, threshold, `missing_value`).
     A pair is a match when at least `matching.matches_required` features clear their threshold.
   - **Edition guard:** a pair whose two editions are both known and different is dropped.
   - **Best match:** for each candidate, only the pairs with its highest `matching.rank_by` score are kept.
   - Candidates with no match are written to `<run>/product/unmatched/`, read by the
     [offer workflow](offer_cluster.md) (`candidates.from_unmatched_of: product`).
5. **Tie-break** (`identity.id_from: target`, `resolve_product_ties` in `src/identity/ids.py`, run by `assign_ids`):
   a candidate matched to several products with the same score keeps one of them, and gets `has_product_tie = true`:
   1. its `previous_item_id`, if it is one of the tied products, so the link is stable from run to run;
   2. otherwise the **oldest product**: the smallest numeric product id (`product-99` before `product-100`), the
      same rule as the cluster anchors (`numeric_id_sort_key` in `src/identity/ids.py`).

   With `--recompute-product-ties` (DAG param `recompute_product_ties`), rule 1 is skipped. `identity.resolve_reference`
   documents this order; it accepts no other value yet
   ([Decisions](../../design/decisions.md#product-tie-break-previous-item_id-then-the-oldest-product)).
6. **Outputs:**
   - `<run>/product/links/`: one row per linked offer (the output contract, `src/common/contract.py`), loaded into
     `sandbox.linked_product`;
   - `<run>/product/assigned/`: the same offers with their match details, read by `evaluate`;
   - MLflow `item_linkage_v2.0_<env>`: count metrics (`sources_product_count`, `candidates_product_count`,
     `matches_product_count`, `duplicated_matches_product_count`, `links_product_count`) and evaluation plots.

## Settings

| Setting | Where | Role |
|---|---|---|
| Matching features and thresholds | `matching.features` | The match gate: title similarity on `oeuvre` must clear the threshold. This is the setting that actually decides a link. |
| `matching.matches_required` | YAML | Features that must match. |
| `matching.rank_by` | YAML | Feature whose score picks the best match of a candidate. |
| `retrieval.filters` | YAML | Exact-match constraints of the vector search. |
| `retrieval.distance_upper_bound` | YAML | Cosine-distance ceiling: all neighbours within it are returned. |
| Vector dimension (`MODEL_TYPE["n_dim"]`) | `src/constants.py` | Pre-truncated upstream and L2-normalized (no reduction in this job). |
| `N_PROBES` / `REFINE_FACTOR` | `src/constants.py` | ANN recall vs accuracy knobs, shared by every workflow. |

The keys marked "Placeholder" in the YAML accept a single value and are not read yet: they mark where a later step of
the [implementation plan](../../design/implementation_plan.md) adds a value.
