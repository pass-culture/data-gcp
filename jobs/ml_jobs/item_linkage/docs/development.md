# Development

## Code layout

Code layout: `main.py` dispatches to one typer command per step in `cli/`, which calls the logic in `src/`
(`preprocessing/`, `retrieval/`, `matching/`, `clustering/`, `identity/`, `evaluation/`, `common/`, `constants.py`).
