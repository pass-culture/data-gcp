# Operations

## DAG `link_items`

```mermaid
flowchart LR
    S["start"] --> PT["prepare_linkage_tables"]
    PT --> IP["import_preserved_links"]
    PT --> IS["import_sources"]
    IP --> IC["import_candidates"]
    IC --> IX["import_export_stats"]
    IS --> ES["export_sources_bq"]
    IX --> EC["export_candidates_bq · export_export_stats_bq"]
    ES --> VM["gce_start_task → fetch_install_code → start_mlflow_run"]
    EC --> VM
    VM --> PD["process_sources · process_candidates"]
    PD --> PW["product<br/>select → retrieve → match → assign_ids → load_links_into_bq → evaluate"]
    PW --> OW["offer_cluster<br/>select → retrieve → match → cluster → assign_ids → load_links_into_bq → evaluate"]
    OW --> EM["export_item_mapping"]
    OW --> RP["report"]
    EM --> STOP["gce_stop_task"] --> E["end"]
    RP --> STOP
```

**Tasks that run in BigQuery**
- `prepare_linkage_tables` runs `prepare_linkage_tables.sql`. It creates `item_offer_mapping` if it is missing and
  adds the `link_method` / `linked_at` / `has_product_tie` columns if they are missing, so the candidates query can read them on the
  first run.
- `import_preserved_links` writes this run's preserved links to `tmp_<env>`, before `import_candidates`.
  `import_candidates` and `export_item_mapping` both read that table. If it has expired, clearing either task alone
  fails: clear from `import_preserved_links` instead (or the whole run).
- `import_export_stats` runs `linkage_export_stats.sql` after `import_candidates`: the offers of the previous mapping
  that are no longer candidates, by previous `link_method` and reason, and the new offers that did not enter (no
  embedding yet). `export_export_stats_bq` writes it as NDJSON to `<run>/export_stats/data-*.ndjson`, read by `report`.
- `import_*` write to `tmp_<env>`.
- `<workflow>.load_links_into_bq` loads `<run>/<workflow>/links/` into `sandbox_<env>.linked_<workflow>` (`WRITE_TRUNCATE`).
- `export_item_mapping` writes to `ml_linkage_<env>` (`WRITE_TRUNCATE`).

**Everything else** runs on the VM `linkage-item-<env>`, reading and writing parquet under the run folder
`<run>` = `gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/`. Each VM task runs `uv run python main.py <step>`
from `jobs/ml_jobs/item_linkage` (`main.py` → `cli/<step>.py` → `src/workflows/<step>.py`).

The DAG builds one task group per entry of `LINKAGE_WORKFLOWS` (`name`, `priority`, `steps`), in list order, and one VM
task per step: `<workflow>.<step>` runs `main.py <step> --workflow <workflow> --run-path <run>`. `name` and `steps` must
match `configs/workflows/<name>.yaml`: the CLI fails on an unknown workflow, `tests/test_config.py` checks the steps of
each YAML, and `check_constraints.py` of the `item-linkage-plan` skill compares the two lists.

| Step | Tasks | Reads | Writes |
|---|---|---|---|
| `start_run` | `start_mlflow_run` | DAG params | `<run>/mlflow_run_id.txt`, a new MLflow run |
| `preprocess` | `process_sources`, `process_candidates` | `<run>/sources_data`, `<run>/candidates_data` | `<run>/sources_clean`, `<run>/candidates_clean` |
| `select` | `<workflow>.select` | `<run>/*_clean`, `<run>/<from_unmatched_of>/unmatched` | `<run>/<workflow>/candidates`, `<run>/<workflow>/targets` |
| `retrieve` | `<workflow>.retrieve` | candidates, targets | `<run>/<workflow>/retrieval` |
| `match` | `<workflow>.match` | candidates, targets, retrieval | `<run>/<workflow>/matches`, `<run>/<workflow>/unmatched` |
| `cluster` | `offer_cluster.cluster` | matches | `<run>/<workflow>/clusters` |
| `assign_ids` | `<workflow>.assign_ids` | matches or clusters | `<run>/<workflow>/assigned`, `<run>/<workflow>/links` |
| `evaluate` | `<workflow>.evaluate` | candidates, assigned | MLflow |
| `report` | `report`, once after the last workflow, next to `export_item_mapping`: a failed report does not block the mapping | `<run>/candidates_clean`, each workflow's `candidates`, `retrieval`, `matches`, `links`, `<run>/export_stats` | `<run>/report/`, MLflow artifacts `report/` and metrics ([Observability](design/observability.md)) |

**MLflow:** `start_mlflow_run` creates one MLflow run per DAG run in `item_linkage_v2.0_<env>`, named
`run_<run date>` (the date of `linked_at`) and tagged with `env`, `dag_run_id`, `branch` and `git_sha`; it logs the DAG
params as `dag_<param>`. Its id is kept in `<run>/mlflow_run_id.txt`: `match`, `assign_ids`, `evaluate` and `report` log to that
run, and fail if it is missing. A retry or a clear of the same DAG run resumes it; another DAG run never does.

`--batch-size` applies to `preprocess`, `select` and `retrieve`. `--recompute-product-ties` applies to `assign_ids`;
workflows with `identity.id_from: anchor` ignore it. The GCS layout is in `src/workflows/paths.py`; `links` follows the
output contract of `src/common/contract.py` (`offer_id`, `item_id`, `link_method`, `has_product_tie`).

The DAG has `max_active_runs=1`: each run reads the mapping written by the previous one, and the sandbox tables
`linked_<workflow>` are shared, so a manual run waits for the scheduled one to finish.

### Params

| Param | Default | Effect |
|---|---|---|
| `branch` | `production` in prod, `master` elsewhere | code checked out on the VM |
| `instance_type` | `n1-standard-2` dev · `n1-standard-8` stg · `n1-standard-32` prod | VM size |
| `instance_name` | `linkage-item-<env>` | VM name |
| `batch_size` | `100000` | rows per batch in the Python steps |
| `preserved_link_methods` | `["product_linkage"]` | heuristics whose links the run keeps instead of recomputing; accepted values: `product_linkage` (see [Mapping](pipeline/mapping.md)) |
| `recompute_product_ties` | `false` | also recompute the preserved links flagged `has_product_tie`, and only those; ties keep the oldest product instead of the previous `item_id` |
| `run_report` | `true` | compute the run report (`import_export_stats` and `report`); `false` makes both no-ops, the rest of the run is unchanged |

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

`<run>` is any folder with the parquet exports of a run (`sources_data/`, `candidates_data/`). Each workflow step only needs
`--workflow` and `--run-path`.

- Preprocess data (sources, then candidates):
  ```bash
  uv run python main.py preprocess --input-path '<run>/sources_data/data-*.parquet' --output-path <run>/sources_clean --batch-size 100000
  uv run python main.py preprocess --input-path '<run>/candidates_data/data-*.parquet' --output-path <run>/candidates_clean --batch-size 100000
  ```

- Run the product workflow:
  ```bash
  uv run python main.py select --workflow product --run-path <run> --batch-size 100000
  uv run python main.py retrieve --workflow product --run-path <run> --batch-size 100000
  uv run python main.py match --workflow product --run-path <run>
  uv run python main.py assign_ids --workflow product --run-path <run>
  uv run python main.py evaluate --workflow product --run-path <run>
  ```

- Run the offer workflow: the same commands with `--workflow offer_cluster`, plus
  `uv run python main.py cluster --workflow offer_cluster --run-path <run>` between `match` and `assign_ids`.

- Report on the run, after the last workflow (needs `<run>/mlflow_run_id.txt`, from `start_run`):
  ```bash
  uv run python main.py report --run-path <run> --workflow product --workflow offer_cluster --run-date 2026-12-30
  ```

## Notes

- All paths and parameters should match those defined in the DAG config.
- The workflow requires access to GCP resources (BigQuery, GCS, GCE).
