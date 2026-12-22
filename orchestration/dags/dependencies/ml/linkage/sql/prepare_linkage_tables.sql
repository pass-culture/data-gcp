-- Idempotent bootstrap of the tables read back by the linkage queries.
-- item_offer_mapping is read by the next run (candidates pool, carry-over), so
-- it must exist with its link_method / linked_at columns before the first run
-- that writes them.
create table if not exists `{{ params.ml_linkage_dataset }}.item_offer_mapping` (
    item_id string, offer_id string, link_method string, linked_at date
)
;

alter table `{{ params.ml_linkage_dataset }}.item_offer_mapping`
add column if not exists link_method string,
add column if not exists linked_at date
;

-- Snapshot of the mapping before this run rewrites it: compared with the new
-- mapping by linkage_run_metrics.sql, and a one-step rollback if needed.
create or replace table `{{ params.ml_linkage_dataset }}.item_offer_mapping_previous`
as
select *
from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
;

-- One row per (run, metric, link_method), appended by linkage_run_metrics.sql.
create table if not exists `{{ params.ml_linkage_dataset }}.linkage_run_metrics` (
    run_date date,
    dag_run_id string,
    mlflow_run_id string,
    identifier_linkage string,
    metric string,
    link_method string,
    value float64
)
partition by run_date
;

alter table `{{ params.ml_linkage_dataset }}.linkage_run_metrics`
add column if not exists mlflow_run_id string
;
