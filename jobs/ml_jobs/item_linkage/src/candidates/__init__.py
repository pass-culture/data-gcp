"""What a workflow links: the schema and selection rule of each candidate type.

The DAG builds the candidates pool in BigQuery (`linkage_item_candidates_data.sql`); this package only selects a
workflow's candidates from it. `offers.py` is the only type today; `items.py` comes with the work level (step 6).
"""
