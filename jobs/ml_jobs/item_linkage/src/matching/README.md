# Matching

Links candidates to the items they match: backend products in the product workflow, other offers in the offer
workflow.

## Commands

`cli/matching.py` (also reachable as `main.py matching ...`):

| Command | What it does |
|---|---|
| `build-index` | Loads the items to match against into a LanceDB table (`metadata/vector`) and builds its IVF-PQ index and scalar indexes. |
| `retrieve` | For every candidate, returns the indexed items with the same edition and subcategory within the cosine-distance bound. |
| `link` | Scores the retrieved pairs with Jaro-Winkler on `oeuvre`, keeps the best matches above the threshold, logs the counts to MLflow, and writes the links and the unmatched candidates. |
| `assign-clusters` | Offer workflow only: turns links into connected components with stable `item_cluster_o<offer_id>` ids. |

## Modules

| File | Responsibility |
|---|---|
| `semantic_space.py` | LanceDB table creation and indexing, and `SemanticSpace` (filtered vector search). |
| `retrieval.py` | Concurrent vector search of every candidate. |
| `record_linkage.py` | Pair scoring (`setup_matching`, `get_links`), best-match selection, `link_records`, MLflow counts. |
| `clustering.py` | Graph clustering and deterministic cluster ids. |
| `constants.py` | Index, retrieval and matching settings (`MATCHING_FEATURES`, `SEMANTIC_RETRIEVAL_UPPER_BOUND`...). |

The behaviour of this domain in the linkage flow is described in [`docs/domains/matching.md`](../../docs/domains/matching.md).
