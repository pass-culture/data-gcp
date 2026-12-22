# Matching

Part of the [item linkage flow](../linkage_flow.md). Python domain `matching` (`cli/matching.py`, `src/matching/`, see
its [README](../../src/matching/README.md)). It runs twice per DAG run: the **product workflow** links candidates to
backend products, then the **offer workflow** groups the remaining candidates into clusters.

> **Status:** sections marked **(planned)** describe the target behaviour, not yet implemented.
> Everything else describes the current code.

| Command | What it does |
|---|---|
| `matching build-index` | loads the items to match against into a LanceDB IVF-PQ index |
| `matching retrieve` | for every candidate, returns the indexed items that pass the filters and the distance bound |
| `matching link` | scores the retrieved pairs, keeps the best ones, writes the links and the unmatched candidates |
| `matching assign-clusters` | offer workflow only: turns links into clusters with stable ids |

## Scope

Title matching is the last resort, for offers no identifier can link:

| Offer | Linked by | Title matching? |
|---|---|---|
| attached to a backend product (`offer_product_id`) | the backend: `product-<id>` | no |
| no backend product, valid EAN/ISBN in its field or description | [identifier linkage](identifier.md) (`identifier_*`, `ean_group`) | no, when `identifier_linkage = live` |
| no backend product, no identifier | ML product workflow, then offer workflow | **yes** |

With `identifier_linkage = shadow` or `off`, offers with an identifier still go through title matching: the
identifier links are computed but not used in the mapping.

---

## 1. Order of comparisons

For one candidate, both workflows apply the same steps, in this order. A pair dropped at a step is not seen by the
next ones.

| # | Step | Where | Compares | Keeps |
|---|---|---|---|---|
| 1 | Filter | `matching retrieve` (LanceDB `where`) | `offer_subcategory_id`, `edition` | same subcategory, same edition or both null |
| 2 | Shortlist | `matching retrieve` (vector search) | offer-name embeddings | cosine distance ≤ 0.1 (`nprobes = 5`, `refine_factor = 10`, no cap on the number of neighbours) |
| 3 | Score | `matching link` (`get_links`) | Jaro-Winkler on `oeuvre` | score ≥ 0.90 (product) / 0.95 (offer); an empty `oeuvre` scores 0 |
| 4 | Edition guard | `matching link` (`postprocess_matching`) | `edition` | not both known and different (a safety net: step 1 already filters editions) |
| 5 | Best score | `matching link` (`postprocess_matching`) | the scores of the candidate's pairs | the pairs equal to the candidate's highest score |

`performer`, `offer_description` and identifiers are loaded but not compared. The identifier linkage is a separate
step: it compares `ean13` only, by exact equality.

## 2. Ties

A candidate is **tied** when, after step 5, several pairs share its highest score: two or more items score exactly
the same on `oeuvre`. This happens when several items have the same cleaned title, e.g. albums named "Best of" by
different artists. MLflow counts them in `<type>_tied_offers_count` and `<type>_tied_offers_rate`.

| Workflow | What is kept | Resolution |
|---|---|---|
| Product | every tied product, one row each in `sandbox.linked_product` | `build_mapping.sql` keeps one row per offer: the highest `item_id` in string order (`product-9` before `product-10`). The choice is deterministic but carries no meaning |
| Offer | every pair at the best score, which is always 1.0 (self-pair, below), as an edge of the graph | no choice: every offer with the same `oeuvre` ends up in the same cluster, and clusters joined by a pair merge |
| Identifier | — | no ties: one `ean13` per offer; several products for one EAN give an `ean-<ean13>` item instead of a pick |

An offer linked by several methods gets one mapping row: the lowest `link_priority` wins, then the highest `item_id`
(see [mapping.md](mapping.md)).

---

## 3. Product workflow

Links candidates to backend products. Task group `product_workflow`:

| # | Task | Command | Output |
|---|---|---|---|
| 1 | `prepare_offer_to_product_candidates` | `preprocessing split --linkage-type product` | candidates and sources of the synchro subcategories |
| 2 | `build_product_linkage_vector` | `matching build-index --linkage-type product` | LanceDB index of the sources |
| 3 | `get_product_linkage_candidates` | `matching retrieve --linkage-type product` | retrieved pairs |
| 4 | `link_products` | `matching link --linkage-type product` | linked pairs, unmatched candidates |
| 5 | `load_linked_product_into_bq` | BigQuery load, `WRITE_TRUNCATE` | `sandbox.linked_product` |
| 6 | `evaluate_product_linkage` | `evaluation coverage --linkage-type product` | MLflow metrics and plots |

1. **Scope:** candidates whose `offer_subcategory_id` is a synchro subcategory (`LIVRE_PAPIER`,
   `SUPPORT_PHYSIQUE_MUSIQUE_CD`, `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE`, `SEANCE_CINE`), against the sources of the same
   subcategories.
2. **Index:** the sources go into a LanceDB IVF-PQ index (cosine distance, 16 sub-vectors; 1,500 partitions in prod,
   128 elsewhere).
3. **Retrieval:** steps 1-2 of the order of comparisons. A candidate without edition only retrieves sources without
   edition, and the reverse.
4. **Matching:** steps 3-5, threshold 0.90. A tie keeps several products.
5. **Outputs:**
   - the matches go to `sandbox.linked_product`, every tied product included;
   - candidates with no match are passed to the offer workflow as "unmatched elements".

## 4. Offer workflow

Groups candidates that have no product into clusters of copies of the same work. Task group `offer_workflow`. There
are no sources: the candidates are compared with each other.

| # | Task | Command | Output |
|---|---|---|---|
| 1 | `prepare_offer_to_offer_candidates` | `preprocessing split --linkage-type offer` | candidates of the offer workflow |
| 2 | `build_offer_linkage_vector` | `matching build-index --linkage-type offer` | LanceDB index of the candidates |
| 3 | `get_offer_linkage_candidates` | `matching retrieve --linkage-type offer` | retrieved pairs |
| 4 | `link_offers` | `matching link --linkage-type offer` | linked pairs, unmatched candidates |
| 5 | `assign_linked_ids` | `matching assign-clusters` | one row per (offer, cluster) |
| 6 | `load_linked_offer_into_bq` | BigQuery load, `WRITE_TRUNCATE` | `sandbox.linked_offer` |
| 7 | `evaluate_offer_linkage` | `evaluation coverage --linkage-type offer` | MLflow metrics and plots |

### Scope

Candidates **outside** the synchro subcategories (DVDs, art supplies, instruments, shows...), plus the synchro
candidates the product workflow did not match. A candidate linked to a product never enters the offer workflow.

In `live`, the offers with an identifier link also join, as **anchors**, whatever their subcategory. Their own item
stays the identifier's, but the clusters they fall in can take it (`identifier_cluster`, see
[mapping.md](mapping.md#identifier-clusters)).

### Index and retrieval

The candidates go into their own LanceDB index, with the same settings as the product index, and each candidate is
searched with the same filters and distance bound. The candidate is in the index it searches, so it **always
retrieves itself**, at distance 0.

### Matching

Steps 3-5, with a threshold of 0.95. Because of self-retrieval, the pair (candidate, itself) scores 1.0 whenever
`oeuvre` is not empty. The best score is therefore always 1.0, and **only pairs with exactly the same `oeuvre`
survive**: in practice, the 0.95 threshold never applies. `harry poter` is not linked to `harry potter`; `Deux frères`
and `DEUX FRERES` are (same `oeuvre` after cleaning).

Outputs: the kept pairs, self-pairs included; candidates without any pair (empty `oeuvre`) as unmatched.

### Clustering

`matching assign-clusters` (`src/matching/clustering.py`):
1. **Graph:** every kept pair is an edge between two offers.
2. **Components:** each connected component is a cluster. Links are transitive: if A matches B and B matches C, A
   and C are in the same cluster even if they were never compared.
3. **Singletons dropped:** a component holding only one offer (linked to itself only) is not a cluster; the offer
   gets no mapping row.
4. **Self-pairs removed**, then one row per (offer, cluster).
5. **Id:** `item_cluster_o<offer_id>`, where `<offer_id>` is the smallest numeric offer id of the cluster. The id
   stays the same while that offer is in the cluster: when newer offers join, the oldest offer is still the anchor;
   when clusters merge, the oldest anchor wins; when a cluster splits, the part holding the anchor keeps the id.

**Effective rule.** Two offers end up in the same cluster when a chain of pairs connects them, each pair having the
same subcategory, the same edition (or none), names within cosine 0.1, and the same `oeuvre`. Since title equality is
transitive, a cluster in practice gathers the offers sharing (subcategory, edition, `oeuvre`).

### Outputs

- **`sandbox.linked_offer`:** `item_id_candidate` (`offer-<offer_id>`), `new_item_id` (the cluster id) and the
  offer's cleaned columns, rewritten at each run.
- **Mapping:** `link_method` `offer_clustering`, the lowest priority: any other link of the offer wins.
- **Metrics:** self-pairs count as links in the `matching link` metrics. `offer_linked_offers_count` is close to the
  number of candidates, and `offer_tied_offers_count` counts the candidates that have at least one duplicate, i.e.
  roughly the clustered offers. The coverage of `evaluation coverage` is computed after clustering, singletons
  excluded, so it is the share of clustered candidates.

---

## 5. Title rules

### Why titles need care

Both workflows decide on the cleaned title alone. A title identifies the work only when it is specific. Many product
titles are generic: an album is often named just "Best of", "Live" or "Greatest Hits", the artist being stored in a
separate field; books are named "Fables", "Poèmes", "Paris"... On such titles, hundreds of products score the same,
and a decision on the title alone links the offer to an arbitrary one.

| Subcategory | Title | Products with the same title |
|---|---|---|
| `LIVRE_PAPIER` | xxx | ~3,000 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | best of | ~570 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | greatest hits | ~400 |
| `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE` | tbc | ~400 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | live | ~350 |
| `LIVRE_PAPIER` | paris | ~250 |
| `LIVRE_PAPIER` | oeuvres | ~240 |

The cleaning ([preprocessing.md](preprocessing.md)) makes titles comparable; the decision tree below makes sure a
generic title is never enough on its own.

### Decision tree (product workflow)

For one candidate offer, after retrieval (same subcategory, same edition or both without edition, cosine ≤ 0.1).

```mermaid
flowchart TD
    A[Candidate offer] --> B{oeuvre empty?<br/>placeholder or too short}
    B -- yes --> X1[No product link<br/>→ offer workflow]
    B -- no --> C[Shortlisted products<br/>same subcategory, same edition or both none]
    C --> D{Both editions known<br/>and different?}
    D -- yes --> D1[Drop the pair]
    D -- no --> E{title score ≥ 0.90?}
    E -- no --> D1
    E -- yes --> F{Generic title?<br/>≥ GENERIC_TITLE_MIN_PRODUCTS products}
    F -- no --> H[Keep the pair]
    F -- yes --> G{Both performers known<br/>and performer score ≥ 0.90?}
    G -- no --> D1
    G -- yes --> H
    H --> I[Keep the best pairs:<br/>highest title score,<br/>then highest performer score]
    I --> J{How many products left?}
    J -- none --> X1
    J -- 1 --> L[Link to that product]
    J -- "2 to MAX_TIED_PRODUCTS" --> M[Link to one of them<br/>tie-break: item_id desc]
    J -- "more than MAX_TIED_PRODUCTS" --> X2[Ambiguous: no product link<br/>→ offer workflow]
```

| Node | Today | Planned |
|---|---|---|
| Empty `oeuvre` | only for empty names | also placeholders and too-short titles |
| Edition guard | yes | unchanged |
| Title threshold | Jaro-Winkler ≥ 0.90 | unchanged |
| Generic title check | none | performer required |
| Best pairs | highest title score only | title score, then performer score |
| Ambiguity cap | none, every tie is kept | more than `MAX_TIED_PRODUCTS` → no link |
| Tie-break | `item_id desc` (in the mapping) | unchanged, for the few ties left |

#### Generic title **(planned)**

A title is generic when at least `GENERIC_TITLE_MIN_PRODUCTS` distinct **products** of the same subcategory share
the same `oeuvre`. Counting products, not offers, detects homonyms rather than popularity: a book offered by
dozens of venues is one product and stays non-generic.

For a generic title, the title proves nothing: the pair is kept only if both sides have a performer and they match.

| Offer | Product | Decision |
|---|---|---|
| best of — queen | best of — queen | kept |
| best of — queen | best of — abba | dropped |
| best of — (none) | best of — queen | dropped |
| one piece — oda | one piece — oda | kept (not generic) |

#### Performer tie-break **(planned)**

For books, `performer` is always empty: the author is in `author` (and the publisher in `book_editor`), so
"performer" here means `author` for `LIVRE_PAPIER`.

Among the pairs left, the best are those with the highest title score, then the highest performer score.
Ties between homonyms disappear when one of them has the right artist or author, without losing the link.

#### Ambiguity cap **(planned)**

If more than `MAX_TIED_PRODUCTS` products remain equally good, the offer is not linked to a product: any pick would be
arbitrary. It stays unmatched and goes on to the offer workflow.

### Offer workflow

Same cleaning and same tree, with these differences:

| | Product workflow | Offer workflow |
|---|---|---|
| Compared with | products | other offers |
| Title threshold | 0.90 | 0.95 in the code; in practice exact `oeuvre` equality, since each offer also matches itself at 1.0 |
| Generic title check **(planned)** | yes | yes, with the same product title counts |
| Ambiguity cap | yes **(planned)** | no |
| Result | one product per offer | links between offers, grouped into clusters |

There is no ambiguity cap in the offer workflow: many equal matches are normal there (the same book offered by
several venues). The generic title check is what keeps unrelated "Best of" offers from merging into one cluster.

---

## 6. Parameters

| Constant | Where | Value | Role |
|---|---|---|---|
| `RETRIEVAL_FILTERS` | `src/matching/constants.py` | `edition`, `offer_subcategory_id` | retrieval filters |
| `SEMANTIC_RETRIEVAL_UPPER_BOUND` | `src/matching/constants.py` | 0.1 | cosine distance bound |
| `N_PROBES`, `REFINE_FACTOR` | `src/matching/constants.py` | 5, 10 | vector search accuracy |
| `NUM_PARTITIONS`, `NUM_SUB_VECTORS` | `src/matching/constants.py` | 1,500 in prod (128 elsewhere), 16 | index settings |
| `MATCHING_FEATURES[*]["oeuvre"]["threshold"]` | `src/matching/constants.py` | 0.90 / 0.95 | title similarity threshold |
| `PLACEHOLDER_TITLES` **(planned)** | `src/preprocessing/constants.py` | `xxx`, `tbc`, `tba`, `sans titre`, `inconnu`, ... | titles treated as empty |
| `GENERIC_TITLE_MIN_PRODUCTS` **(planned)** | `src/matching/constants.py` | ~20 | products sharing a title to call it generic |
| performer threshold **(planned)** | `src/matching/constants.py` | 0.90 | performer match for generic titles |
| `MAX_TIED_PRODUCTS` **(planned)** | `src/matching/constants.py` | ~5 | ties above which no product is linked |

Values marked `~` are starting points, to adjust from the evaluation against identifier links
(see [evaluation.md](evaluation.md)).

### Monitoring **(planned)**

Logged to MLflow for each workflow:

| Metric | Meaning |
|---|---|
| `<type>_placeholder_titles_count` | candidates whose title was treated as empty |
| `<type>_generic_title_pairs_dropped_count` | pairs dropped by the generic title check |
| `product_ambiguous_offers_count` | offers left unlinked by the ambiguity cap |
| `ref_field_product_*` by segment | precision and recall against identifier links, for single, tied and generic-title matches |

A change of thresholds is judged on two numbers: `ref_field_product_other_product_rate` (wrong product) must go down,
`ref_field_product_hit_rate` (right product) must not drop much.

## 7. Known limits

- **Title only.** No other field is compared, so homonyms tie (see [Ties](#2-ties)).
- **Short titles.** Jaro-Winkler favours common prefixes: `best of` vs `best of queen` = 0.91, `paris` vs
  `paris 2024` = 0.90. A short title can match a longer one that only starts the same way.
- **Editions.** A year or a code at the end of the name is read as an edition, and `n` + number as a volume
  (see [preprocessing.md](preprocessing.md)).
- **Retrieval.** The vector search uses the name only; homonyms are shortlisted together and only the decision tree
  separates them.
- **Offer workflow is exact.** Spelling variants of a title never cluster.
- **Links already written.** Product links are preserved from one run to the next by default; after a change of
  rules, one run without preserved methods re-links the offers concerned (see [mapping.md](mapping.md)).
