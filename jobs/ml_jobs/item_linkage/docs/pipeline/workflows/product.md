# Product workflow

The product workflow links candidates to backend products.

1. **Scope** (`src/preprocessing/tables.py`): candidates whose `offer_subcategory_id` is a synchro subcategory:
   `LIVRE_PAPIER`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `SEANCE_CINE`.
2. **Index** (`src/retrieval/index.py`): the sources go into a LanceDB IVF-PQ index (cosine distance, 16 sub-vectors;
   1,500 partitions in prod, 128 elsewhere).
3. **Retrieval** (`src/retrieval/candidates.py`): for each candidate, the job looks for sources:
   - with the **same `edition`**: equal values, or both null;
   - with the **same `offer_subcategory_id`**;
   - at a **cosine distance ≤ 0.1** (`nprobes = 5`, `refine_factor = 10`, no cap on the number of neighbours).
4. **Matching** (`src/matching/link.py`):
   - **Score:** each retrieved pair gets a Jaro-Winkler score on `oeuvre`. A pair is a match when the score is
     ≥ 0.90.
   - **Edition guard:** a pair whose two editions are both known and different is dropped.
   - **Best match:** for each candidate, only the pairs with its highest score are kept.
   - **Tie-break** (`resolve_product_ties`): a candidate matched to several products with the same score keeps one of
     them, and gets `has_product_tie = true`:
     1. its `previous_item_id`, if it is one of the tied products, so the link is stable from run to run;
     2. otherwise the **oldest product**: the smallest numeric product id (`product-99` before `product-100`), the
        same rule as the cluster anchors (`numeric_id_sort_key` in `src/identity/ids.py`).

     With `--recompute-product-ties` (DAG param `recompute_product_ties`), rule 1 is skipped.
5. **Outputs:**
   - one row per candidate goes to `sandbox.linked_product`, with `has_product_tie`;
   - candidates with no match are passed to the offer workflow as "unmatched elements";
   - `main.py evaluate` (`src/evaluation/evaluate.py`) logs counts and evaluation plots to MLflow
     (`item_linkage_v2.0_<env>`).

## Thresholds & parameters

All in `src/constants.py`. The Jaro-Winkler gate is the one that actually decides a link.

| Parameter | Value | Role |
|---|---|---|
| Jaro-Winkler on `oeuvre` | `0.90` product · `0.95` offer | The match gate. Title similarity must clear it. |
| `MATCHES_REQUIRED` | `1` | Features that must match — only `oeuvre` is compared, so one is enough. |
| `RETRIEVAL_FILTERS` | `edition`, `offer_subcategory_id` | Exact-match constraints during vector search. |
| `SEMANTIC_RETRIEVAL_UPPER_BOUND` | `0.1` | Cosine-distance ceiling on retrieved neighbors. All neighbors within this bound are returned (no fixed count cap). |
| Vector dimension (`MODEL_TYPE["n_dim"]`) | `128` | Pre-truncated upstream & L2-normalized (no reduction in this job). |
| `N_PROBES` / `REFINE_FACTOR` | `5` / `10` | ANN recall vs accuracy knobs. |
| Cluster keep rule | edges > 1 | Drops single-edge clusters (may also drop simple pairs). |
