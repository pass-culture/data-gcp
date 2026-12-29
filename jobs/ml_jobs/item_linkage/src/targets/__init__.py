"""What a workflow links its candidates to (`targets` in the workflow config).

- `products.py`: the backend products, exported by the DAG (`linkage_item_sources_data.sql`);
- `self`: the candidates themselves (offer clusters). There is nothing to select, so it has no module: the steps
  read the candidates (`WorkflowPaths.targets`).

`existing_groups.py` (clusters, EAN groups or works already built) comes with the incremental mode (step 5).
"""
