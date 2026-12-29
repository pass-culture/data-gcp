# Operations

## DAG `link_items`

```mermaid
flowchart LR
    S["start"] --> PT["prepare_linkage_tables"]
    PT --> IP["import_preserved_links"]
    PT --> IS["import_sources"]
    IP --> IC["import_candidates"]
    IS --> ES["export_sources_bq"]
    IC --> EC["export_candidates_bq"]
    ES --> VM["gce_start_task → fetch_install_code"]
    EC --> VM
    VM --> PD["process_sources · process_candidates"]
    PD --> PW["product_workflow<br/>prepare → index → candidates → link → load → evaluate"]
    PW --> OW["offer_workflow<br/>prepare → index → candidates → link → assign ids → load → evaluate"]
    OW --> EM["export_item_mapping"]
    EM --> STOP["gce_stop_task"] --> E["end"]
```

**Tasks that run in BigQuery**
- `prepare_linkage_tables` runs `prepare_linkage_tables.sql`. It creates `item_offer_mapping` if it is missing and
  adds the `link_method` / `linked_at` / `has_product_tie` columns if they are missing, so the candidates query can read them on the
  first run.
- `import_preserved_links` writes this run's preserved links to `tmp_<env>`, before `import_candidates`.
  `import_candidates` and `export_item_mapping` both read that table. If it has expired, clearing either task alone
  fails: clear from `import_preserved_links` instead (or the whole run).
- `import_*` write to `tmp_<env>`.
- `load_linked_*` write to `sandbox_<env>` (`WRITE_TRUNCATE`).
- `export_item_mapping` writes to `ml_linkage_<env>` (`WRITE_TRUNCATE`).

**Everything else** runs on the VM `linkage-item-<env>`, reading and writing parquet under
`gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/`. Each VM task runs `uv run python main.py <command>` from
`jobs/ml_jobs/item_linkage` (`main.py` → `cli/<command>.py` → `src/`):

| Command | Tasks | Code |
|---|---|---|
| `preprocess` | `process_sources`, `process_candidates` | `src/preprocessing/catalog.py` |
| `prepare-tables` | `prepare_offer_to_product_candidates`, `prepare_offer_to_offer_candidates` | `src/preprocessing/tables.py` |
| `retrieve build-index` | `build_product_linkage_vector`, `build_offer_linkage_vector` | `src/retrieval/index.py` |
| `retrieve candidates` | `get_product_linkage_candidates`, `get_offer_linkage_candidates` | `src/retrieval/candidates.py` |
| `match` | `link_products`, `link_offers` | `src/matching/link.py`, ties in `src/identity/ids.py` |
| `cluster` | `assign_linked_ids` | `src/clustering/graph.py`, cluster ids in `src/identity/ids.py` |
| `evaluate` | `evaluate_product_linkage`, `evaluate_offer_linkage` | `src/evaluation/evaluate.py` |

The DAG has `max_active_runs=1`: each run reads the mapping written by the previous one, and the sandbox tables
`linked_product` / `linked_offer` are shared, so a manual run waits for the scheduled one to finish.

### Params

| Param | Default | Effect |
|---|---|---|
| `branch` | `production` in prod, `master` elsewhere | code checked out on the VM |
| `instance_type` | `n1-standard-2` dev · `n1-standard-8` stg · `n1-standard-32` prod | VM size |
| `instance_name` | `linkage-item-<env>` | VM name |
| `batch_size` | `100000` | rows per batch in the Python steps |
| `preserved_link_methods` | `["product_linkage"]` | heuristics whose links the run keeps instead of recomputing; accepted values: `product_linkage` (see [Mapping](pipeline/mapping.md)) |
| `recompute_product_ties` | `false` | also recompute the preserved links flagged `has_product_tie`, and only those; ties keep the oldest product instead of the previous `item_id` |

**Examples**
- `preserved_link_methods=["product_linkage"]` (default) keeps the existing product links and recomputes the clusters.
- `preserved_link_methods=[]` recomputes every link. Use it to re-run the product linkage on every offer, for example after
  a change to the product matching or to correct existing links.
- `preserved_link_methods=["offer_clustering"]` is rejected when the run is triggered.
- `recompute_product_ties=true` relinks only the offers whose product was picked by the tie-break, and resolves every
  tie of the run with the oldest-product rule, ignoring the previous `item_id`. Use it after a change to that rule
  (`resolve_product_ties` in `src/identity/ids.py`), instead of recomputing every link with `[]`.

## How to Run

The recommended way to run the workflow is via Airflow, which will handle all orchestration and dependencies.
To run a step manually, call `uv run python main.py <command>` from this folder, in the order above and with the
same arguments as in the DAG. `uv run python main.py` with no command lists the commands, and
`uv run python main.py <command> --help` lists its options.

### Example Commands

- Preprocess data:
  ```bash
  uv run python main.py preprocess --input-path <input_parquet> --output-path <output_dir> --batch-size 100000
  ```

- Prepare tables:
  ```bash
  uv run python main.py prepare-tables --linkage-type product --input-candidates-path <candidates_parquet> --output-candidates-path <output_dir> --input-sources-path <sources_parquet> --output-sources-path <output_dir> --batch-size 100000
  ```

- Build semantic space:
  ```bash
  uv run python main.py retrieve build-index --input-path <input_parquet> --linkage-type product --batch-size 100000
  ```

- Generate linkage candidates:
  ```bash
  uv run python main.py retrieve candidates --batch-size 100000 --linkage-type product --input-path <input_parquet> --output-path <output_dir>
  ```

- Link items:
  ```bash
  uv run python main.py match --linkage-type product --input-sources-path <sources_dir> --input-candidates-path <candidates_dir> --linkage-candidates-path <candidates_dir> --output-path <output_dir> --unmatched-elements-path <unmatched_dir>
  ```

- Assign linked IDs (for offers):
  ```bash
  uv run python main.py cluster --input-path <linked_offers_dir> --output-path <linked_w_id_dir>
  ```

- Evaluate linkage:
  ```bash
  uv run python main.py evaluate --input-candidates-path <candidates_dir> --linkage-path <linked_dir> --linkage-type product
  ```

## Notes

- All paths and parameters should match those defined in the DAG config.
- The workflow requires access to GCP resources (BigQuery, GCS, GCE).
