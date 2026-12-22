# Evaluation

Measures each run, and logs the results to the run's MLflow run.

## Commands

`cli/evaluation.py` (also reachable as `main.py evaluation ...`):

| Command | What it does |
|---|---|
| `coverage` | Share of candidates linked, of candidates tied between several matches, and of bookings covered, overall and per subcategory, with PDF plots. |
| `identifier-reference` | Compares the ML links with the identifier (EAN/ISBN) links of the same run: recall, precision and cause of each miss for the product workflow, pair recall for the offer clustering. |

## Modules

| File | Responsibility |
|---|---|
| `coverage.py` | Coverage metrics and plots. |
| `identifier_reference.py` | Evaluation against the identifier links (`evaluate_against_identifiers`). |
| `constants.py` | `EVALUATION_FEATURES`. |

The metrics are described in [`docs/linkage_flow.md`](../../docs/linkage_flow.md), "Evaluation and monitoring".
