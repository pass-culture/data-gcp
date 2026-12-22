# Title cleaning and match decision

How an offer's name is cleaned, and how the record linkage decides which product (or offer) it is linked to.

> **Status:** sections marked **(planned)** describe the target behaviour, not yet implemented.
> Everything else describes the current code.

## Scope

Title matching is the last resort, for offers no identifier can link:

| Offer | Linked by | Title matching? |
|---|---|---|
| attached to a backend product (`offer_product_id`) | the backend: `product-<id>` | no |
| no backend product, valid EAN/ISBN in its field or description | identifier linkage (`identifier_*`, `ean_group`) | no, when `identifier_linkage = live` |
| no backend product, no identifier | ML product workflow, then offer workflow | **yes** |

With `identifier_linkage = shadow` or `off`, offers with an identifier still go through title matching: the
identifier links are computed but not used in the mapping.

## Why titles need care

Both ML workflows decide on the cleaned title (`oeuvre`) with a Jaro-Winkler similarity. A title identifies the work
only when it is specific. Many product titles are generic: an album is often named just "Best of", "Live" or
"Greatest Hits", the artist being stored in a separate field; books are named "Fables", "Poèmes", "Paris"...
On such titles, hundreds of products score the same, and a decision on the title alone links the offer to an
arbitrary one.

Typical generic titles and the number of products sharing them:

| Subcategory | Title | Products with the same title |
|---|---|---|
| `LIVRE_PAPIER` | xxx | ~3,000 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | best of | ~570 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | greatest hits | ~400 |
| `SUPPORT_PHYSIQUE_MUSIQUE_VINYLE` | tbc | ~400 |
| `SUPPORT_PHYSIQUE_MUSIQUE_CD` | live | ~350 |
| `LIVRE_PAPIER` | paris | ~250 |
| `LIVRE_PAPIER` | oeuvres | ~240 |

The cleaning below makes titles comparable; the decision tree makes sure a generic title is never enough on its own.

## 1. Cleaning

Code: `src/preprocessing/cleaning.py`, applied to sources and candidates alike.

| Step | Field | Rule | Example |
|---|---|---|---|
| 1 | `offer_name` | lowercase, trim, remove punctuation and accents | `"Le Saint-Coran "` → `le saintcoran` |
| 2 | `edition` | number after `tome`, `t`, `vol`, `episode`, `n`, or trailing number | `one piece tome 12` → `12` |
| 3 | `oeuvre` | `offer_name` without that number | `one piece tome 12` → `one piece ` |
| 4 **(planned)** | `oeuvre` | trim and collapse repeated spaces | `one piece ` → `one piece`, `greatest  hits` → `greatest hits` |
| 5 **(planned)** | `oeuvre` | placeholder or too short title → empty | `xxx`, `tbc`, `sans titre`, `a` → `None` |
| 6 | `performer` | same as step 1; missing → `unkn` | `"Queen"` → `queen` |
| 7 **(planned)** | `performer` | `unkn` counts as missing when comparing | |

Notes:

- **Edition.** Any trailing number counts as an edition, including a year (`paris 2024`) or a code at the end of the
  name. An edition only separates two titles when both sides have one: `paris` (no edition) matches every
  `paris <year>`.
- **Empty `oeuvre`.** A missing title scores 0 (`missing_value = 0`), so the offer never matches. This is how
  placeholders are kept out of both workflows.
- **Spaces.** Without step 4, the same title with and without a trailing number scores below 1.0
  (`best of` vs `best of ` = 0.975), so real duplicates may lose against a homonym.

## 2. Decision tree (product workflow)

For one candidate offer, after the vector search has shortlisted products of the same subcategory (and edition,
when known).

```mermaid
flowchart TD
    A[Candidate offer] --> B{oeuvre empty?<br/>placeholder or too short}
    B -- yes --> X1[No product link<br/>→ offer workflow]
    B -- no --> C[Shortlisted products<br/>same subcategory, same edition if known]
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

### Generic title **(planned)**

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

### Performer tie-break **(planned)**

For books, `performer` is always empty: the author is in `author` (and the publisher in `book_editor`), so
"performer" below means `author` for `LIVRE_PAPIER`.

Among the pairs left, the best are those with the highest title score, then the highest performer score.
Ties between homonyms disappear when one of them has the right artist or author, without losing the link.

### Ambiguity cap **(planned)**

If more than `MAX_TIED_PRODUCTS` products remain equally good, the offer is not linked to a product: any pick would be
arbitrary. It stays unmatched and goes on to the offer workflow.

## 3. Offer workflow

Same cleaning and same tree, with these differences:

| | Product workflow | Offer workflow |
|---|---|---|
| Compared with | products | other offers |
| Title threshold | 0.90 | 0.95 |
| Generic title check **(planned)** | yes | yes, with the same product title counts |
| Ambiguity cap | yes **(planned)** | no |
| Result | one product per offer | links between offers, grouped into clusters |

There is no ambiguity cap in the offer workflow: many equal matches are normal there (the same book offered by
several venues). The generic title check is what keeps unrelated "Best of" offers from merging into one cluster.

## 4. Parameters

| Constant | Where | Value | Role |
|---|---|---|---|
| `MATCHING_FEATURES[*]["oeuvre"]["threshold"]` | `src/matching/constants.py` | 0.90 / 0.95 | title similarity threshold |
| `PLACEHOLDER_TITLES` **(planned)** | `src/preprocessing/constants.py` | `xxx`, `tbc`, `tba`, `sans titre`, `inconnu`, ... | titles treated as empty |
| `GENERIC_TITLE_MIN_PRODUCTS` **(planned)** | `src/matching/constants.py` | ~20 | products sharing a title to call it generic |
| performer threshold **(planned)** | `src/matching/constants.py` | 0.90 | performer match for generic titles |
| `MAX_TIED_PRODUCTS` **(planned)** | `src/matching/constants.py` | ~5 | ties above which no product is linked |

Values marked `~` are starting points, to adjust from the evaluation against identifier links.

## 5. Monitoring **(planned)**

Logged to MLflow for each workflow:

| Metric | Meaning |
|---|---|
| `<type>_placeholder_titles_count` | candidates whose title was treated as empty |
| `<type>_generic_title_pairs_dropped_count` | pairs dropped by the generic title check |
| `product_ambiguous_offers_count` | offers left unlinked by the ambiguity cap |
| `<type>_tied_offers_count`, `<type>_tied_offers_pct` | offers still tied after the tree |
| `ref_field_product_*` by segment | precision and recall against identifier links, for single, tied and generic-title matches |

A change of thresholds is judged on two numbers: `ref_field_product_other_product_pct` (wrong product) must go down,
`ref_field_product_hit_pct` (right product) must not drop much.

## 6. Known limits

- **Short titles.** Jaro-Winkler favours common prefixes: `best of` vs `best of queen` = 0.91, `paris` vs
  `paris 2024` = 0.90. A short title can match a longer one that only starts the same way.
- **Editions.** A year or a code at the end of the name is read as an edition.
- **Retrieval.** The vector search uses the name only; homonyms are shortlisted together and only the decision tree
  separates them.
- **Links already written.** Product links are preserved from one run to the next by default; after a change of
  rules, one run without preserved methods re-links the offers concerned.
