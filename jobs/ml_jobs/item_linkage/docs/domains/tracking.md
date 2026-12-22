# Tracking

Part of the [item linkage flow](../linkage_flow.md). Each run records what it did in two places:
- **MLflow** (`item_linkage_v2.0_<env>`, one run per DAG run) for the ML steps on the VM: Python domain `tracking`
  (`cli/tracking.py`, `src/tracking/`);
- **BigQuery** (`ml_linkage_<env>.linkage_run_metrics`, one row per run, metric and `link_method`) for the final
  mapping: SQL run by the DAG.

## 1. MLflow run

Every VM step logs into the same MLflow run. `main.py tracking start-run` (DAG task `log_run_context`) creates it at
the start of the run and writes its id to a file on the VM, and the later steps resume it (`start_linkage_run` in
`src/common/mlflow.py`). The run is named `<env>_<identifier_linkage>_<dag_run_id>`, e.g.
`prod_shadow_scheduled__2026-12-23T20:00:00+00:00`. It also prints the id as its last line of output, so the DAG reads it from the task's XCom
(key `result`) and stores it in `linkage_run_metrics.mlflow_run_id`.

**Params** (set once per run, logic in `src/tracking/run_context.py`):

| Param | Content |
|---|---|
| `dag_<param>` | every DAG param: `dag_identifier_linkage`, `dag_preserved_link_methods`, `dag_branch`, `dag_batch_size`... (lists as JSON) |
| `dag_run_id`, `env` | the Airflow run id and the environment |
| `<type>_oeuvre_method`, `<type>_oeuvre_threshold` | the Jaro-Winkler matching of each workflow (`product`, `offer`) |
| `retrieval_*`, `index_*`, `matches_required` | vector-search and index settings |

**Tags** (set when the run is created, to filter runs in the UI, e.g. `tags.identifier_linkage = 'shadow'`):
`identifier_linkage`, `env`, `dag_run_id`, `branch` and `git_sha` (commit checked out on the VM, `unknown` if git
fails). A missing DAG param gives `unknown`.

**Conventions.** Counts end in `_count`; shares end in `_rate`, `_recall` or `_precision` and are between 0 and 1.
Artifacts are under `coverage/<type>/` and `identifier_reference/`.

**Older runs.** Runs made before December 2026 use other names, so their charts do not continue into the new ones:

| Older runs | Current runs |
|---|---|
| run name `run_<date>`, no tags | `<env>_<identifier_linkage>_<dag_run_id>`, tags above |
| `<type>_coverage_pct`, `<type>_tied_offers_pct`, `<type>_booking_coverage_pct` (0–100) | `…_rate` (0–1) |
| `ref_<source>_product_<outcome>_pct`, `ref_cluster_mixed_ean_pct` (0–100) | `…_rate` (0–1) |
| artifacts `plots/<type>/`, `identifier_reference/identifier_reference/` | `coverage/<type>/`, `identifier_reference/` |

The metrics and artifacts logged into the run are described in [evaluation.md](evaluation.md).

## 2. Mapping history (BigQuery)

`prepare_linkage_tables` snapshots the mapping into `ml_linkage_<env>.item_offer_mapping_previous` before the run
rewrites it, and creates `linkage_run_metrics` (and its `mlflow_run_id` column) if missing. After
`export_item_mapping`, `record_linkage_metrics` runs `linkage_run_metrics.sql`, compares the two mappings, and
appends to `ml_linkage_<env>.linkage_run_metrics`:

| Column | Content |
|---|---|
| `run_date` | date of the run that wrote the mapping (newest `linked_at`), partition |
| `dag_run_id` | Airflow run id |
| `mlflow_run_id` | MLflow run of the same DAG run; null if `log_run_context` did not push it |
| `identifier_linkage` | mode of the run |
| `metric`, `link_method`, `value` | one metric per `link_method` |

| `metric` | Offers per `link_method` |
|---|---|
| `mapped_offers` | in the new mapping |
| `preserved_offers` | whose row was carried over from an earlier run |
| `changed_offers` | in both mappings, with a different `item_id` |
| `gained_offers` | in the new mapping only |
| `lost_offers` | in the previous mapping only (with their previous `link_method`) |
| `ean_items` | distinct `ean-*` items (`link_method = 'ean_group'`) |

The snapshot also allows restoring the previous mapping. The first run that writes these metrics compares against a
mapping without `link_method` (and with several rows per tied offer), so its `changed`, `gained` and `lost` values
are not meaningful.

Example, mapped offers and changes per run over the last weeks:

```sql
select
    run_date,
    link_method,
    sum(if(metric = 'mapped_offers', value, 0)) as mapped_offers,
    sum(if(metric = 'changed_offers', value, 0)) as changed_offers,
    sum(if(metric = 'gained_offers', value, 0)) as gained_offers,
    sum(if(metric = 'lost_offers', value, 0)) as lost_offers
from `<project>.ml_linkage_<env>.linkage_run_metrics`
where run_date >= date_sub(current_date(), interval 12 week)
group by run_date, link_method
order by run_date desc, link_method
```
