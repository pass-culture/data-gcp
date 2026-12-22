# Preprocessing

Prepares the sources (offers with a backend product) and the candidates (offers without one) for matching.

## Commands

`cli/preprocessing.py` (also reachable as `main.py preprocessing ...`):

| Command | What it does |
|---|---|
| `clean` | Cleans `offer_name`, `offer_description` and `performer`, extracts `edition` and `oeuvre` from the name, drops zero embeddings and L2-normalizes the others into `vector`. |
| `split` | Keeps the rows of one workflow: synchro subcategories for `--linkage-type product`; the other subcategories, plus the candidates the product workflow did not match, for `--linkage-type offer`. |

## Modules

| File | Responsibility |
|---|---|
| `cleaning.py` | Text cleaning, edition / oeuvre extraction (`EXTRACT_EDITION_PATTERN`, `REMOVE_EDITION_PATTERN`), embedding normalization. |
| `tables.py` | `filter_candidates`: which rows go to which workflow. |
| `constants.py` | `SYNCHRO_SUBCATEGORIES`, `UNKNOWN_PERFORMER`. |

The behaviour of this domain in the linkage flow is described in [`docs/domains/preprocessing.md`](../../docs/domains/preprocessing.md).
