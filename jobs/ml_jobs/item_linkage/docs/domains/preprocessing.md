# Preprocessing

Part of the [item linkage flow](../linkage_flow.md). Python domain `preprocessing` (`cli/preprocessing.py`,
`src/preprocessing/`, see its [README](../../src/preprocessing/README.md)). Two commands:

| Command | DAG tasks | What it does |
|---|---|---|
| `preprocessing clean` | `process_sources`, `process_candidates` | cleans texts, extracts `edition` and `oeuvre`, normalizes vectors |
| `preprocessing split` | first task of each workflow | keeps the candidates (and sources) of one workflow |

> **Status:** rows marked **(planned)** describe the target behaviour, not yet implemented.

## 1. Cleaning: `preprocessing clean`

Code: `src/preprocessing/cleaning.py`, applied to sources and candidates alike.

| Step | Field | Rule | Example |
|---|---|---|---|
| 1 | `offer_name`, `offer_description` | lowercase, trim, remove punctuation and accents | `"Le Saint-Coran "` → `le saintcoran` |
| 2 | `edition` | number after `tome`, `t`, `vol`, `episode`, `n`, or trailing number; the first marker wins | `one piece tome 12` → `12` |
| 3 | `oeuvre` | `offer_name` without the edition patterns and any trailing number | `one piece tome 12` → `one piece ` |
| 4 **(planned)** | `oeuvre` | trim and collapse repeated spaces | `one piece ` → `one piece`, `greatest  hits` → `greatest hits` |
| 5 **(planned)** | `oeuvre` | placeholder or too short title → empty | `xxx`, `tbc`, `sans titre`, `a` → `None` |
| 6 | `performer` | same as step 1; missing → `unkn` | `"Queen"` → `queen` |
| 7 **(planned)** | `performer` | `unkn` counts as missing when comparing | |

Matching compares `oeuvre`; `edition` filters which items are compared (see [matching.md](matching.md)).

Notes:

- **Edition.** Any trailing number counts as an edition, including a year (`paris 2024`) or a code at the end of the
  name. Retrieval only pairs titles with the same edition, or both without one: `paris` (no edition) is never
  compared with `paris 2024`, and `live 1975` is never compared with `live`.
- **Volume markers.** The first marker wins and `n` + number counts as one: `kaiju n°8 tome 3` gives `kaiju n8 tome 3`,
  edition `8`, `oeuvre` `kaiju`, so every volume of the series looks the same.
- **Empty `oeuvre`.** A missing title scores 0 (`missing_value = 0`), so the offer never matches. This is how
  placeholders are kept out of both workflows once step 5 exists.
- **Spaces.** Without step 4, the same title written with different spacing scores below 1.0
  (`jujutsu kaisen - tome 1` → `jujutsu kaisen  `, `jujutsu kaisen tome 1` → `jujutsu kaisen `; `greatest  hits` vs
  `greatest hits` = 0.986), so real duplicates may lose against a homonym.
- **Books have no performer.** For `LIVRE_PAPIER`, `performer` is always empty: the author is in `author` and the
  publisher in `book_editor`, which are not loaded today.

### Vectors

- **Dropped:** rows whose embedding is all zeros.
- **Kept:** each embedding is checked to be 128-dimensional, then L2-normalized into `vector`.

## 2. Split: `preprocessing split`

Code: `src/preprocessing/tables.py`. The synchro subcategories are `LIVRE_PAPIER`, `SUPPORT_PHYSIQUE_MUSIQUE_CD`,
`SUPPORT_PHYSIQUE_MUSIQUE_VINYLE` and `SEANCE_CINE` (`SYNCHRO_SUBCATEGORIES`).

| `--linkage-type` | DAG task | Candidates kept | Sources kept |
|---|---|---|---|
| `product` | `prepare_offer_to_product_candidates` (product workflow) | candidates in a synchro subcategory, identifier anchors excluded | sources in a synchro subcategory |
| `offer` | `prepare_offer_to_offer_candidates` (offer workflow) | candidates **outside** the synchro subcategories, the identifier anchors of every subcategory, and the synchro candidates the product workflow did not match (`--unmatched-elements-path`) | none: candidates are compared with each other |

A candidate linked to a product never enters the offer workflow. Identifier anchors (`is_identifier_anchor`, set by
the candidates query in `live` only, constant `ANCHOR_COLUMN`) never enter the product workflow.
