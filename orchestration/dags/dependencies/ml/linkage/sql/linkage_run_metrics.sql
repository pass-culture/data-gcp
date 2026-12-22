-- Metrics of the mapping written by this run, appended to linkage_run_metrics.
-- | metric           | per link_method: offers ...                          |
-- | mapped_offers    | in the new mapping                                   |
-- | preserved_offers | whose row was carried over from an earlier run       |
-- | changed_offers   | in both mappings, with a different item_id           |
-- | gained_offers    | in the new mapping only                              |
-- | lost_offers      | in the previous mapping only (link_method of before) |
-- | ean_items        | distinct ean-* items (link_method ean_group)         |
-- The run date is the newest linked_at of the new mapping, so a run crossing
-- midnight keeps one date. mlflow_run_id is the MLflow run of the same DAG run,
-- printed by the log_run_context task and read from its XCom.
insert into `{{ params.ml_linkage_dataset }}.linkage_run_metrics` (
    run_date,
    dag_run_id,
    mlflow_run_id,
    identifier_linkage,
    metric,
    link_method,
    value
)
with
    current_mapping as (
        select offer_id, item_id, link_method, linked_at
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
    ),

    previous_mapping as (
        select offer_id, item_id, link_method
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping_previous`
    ),

    this_run as (select max(linked_at) as run_date from current_mapping),

    compared as (
        select
            current_mapping.item_id as current_item_id,
            previous_mapping.item_id as previous_item_id,
            coalesce(
                current_mapping.link_method, previous_mapping.link_method
            ) as link_method
        from current_mapping
        full outer join
            previous_mapping on current_mapping.offer_id = previous_mapping.offer_id
    ),

    metrics as (
        select 'mapped_offers' as metric, link_method, count(*) as value
        from current_mapping
        group by link_method
        union all
        select 'preserved_offers' as metric, link_method, count(*) as value
        from current_mapping
        where linked_at < (select this_run.run_date from this_run)
        group by link_method
        union all
        select
            'changed_offers' as metric,
            link_method,
            countif(current_item_id != previous_item_id) as value
        from compared
        where current_item_id is not null and previous_item_id is not null
        group by link_method
        union all
        select 'gained_offers' as metric, link_method, count(*) as value
        from compared
        where previous_item_id is null
        group by link_method
        union all
        select 'lost_offers' as metric, link_method, count(*) as value
        from compared
        where current_item_id is null
        group by link_method
        union all
        select
            'ean_items' as metric,
            'ean_group' as link_method,
            count(distinct item_id) as value
        from current_mapping
        where item_id like 'ean-%'
    )

select
    (select this_run.run_date from this_run) as run_date,
    '{{ run_id }}' as dag_run_id,
    nullif(
        '{{ task_instance.xcom_pull(task_ids="log_run_context", key="result") or "" }}',
        ''
    ) as mlflow_run_id,
    '{{ params.identifier_linkage }}' as identifier_linkage,
    metric,
    link_method,
    cast(value as float64) as value
from metrics
