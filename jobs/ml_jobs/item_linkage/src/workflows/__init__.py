"""Workflow steps: each entry point composes the domain modules for one workflow config, with no logic of its own.

`paths.py` is the GCS layout shared with the DAG. The steps live with their domain (`retrieval/`, `matching/`,
`clustering/`, `identity/`, `evaluation/`); `select.py` builds the candidate and target sets.
"""
