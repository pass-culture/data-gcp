# Evaluation

Measures each run, and logs the results to the run's MLflow run.

## Commands

`cli/evaluation.py` (also reachable as `main.py evaluation ...`):

| Command | What it does |
|---|---|
| `coverage` | Share of candidates linked, of candidates tied between several matches, and of bookings covered, overall and per subcategory (MLflow metrics, a CSV and PDF plots under `coverage/<type>/`). |
| `identifier-reference` | Compares the ML links with the identifier (EAN/ISBN) links of the same run: recall, precision and cause of each miss for the product workflow, pair recall for the offer clustering (CSVs under `identifier_reference/`). |

## Modules

| File | Responsibility |
|---|---|
| `coverage.py` | Coverage metrics and plots. |
| `identifier_reference.py` | Evaluation against the identifier links (`evaluate_against_identifiers`). |
| `constants.py` | `EVALUATION_FEATURES`. |

The metrics are described in [`docs/domains/evaluation.md`](../../docs/domains/evaluation.md).
