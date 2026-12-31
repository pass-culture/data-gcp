-- Offers the report step cannot see, because they are not candidates
-- (jobs/ml_jobs/item_linkage/docs/design/observability.md, section 2):
-- - the offers of the previous mapping that left the pipeline, by previous
-- link_method and reason, the first that applies: deleted, got_product,
-- event, preserved, no_embedding (other: none of these, should stay empty);
-- - the eligible offers created since the previous run that did not enter it
-- (reason new_not_entered, link_method null): no embedding yet.
-- Run after import_candidates, exported to <run>/export_stats as NDJSON.
-- params.run_report false: an empty table of the same columns, nothing scanned.
{% if params.run_report %}
    with
        previous_mapping as (
            select offer_id, item_id, link_method, linked_at
            from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
            qualify
                row_number() over (
                    partition by offer_id order by linked_at desc, item_id desc
                )
                = 1
        ),
        previous_run as (select max(linked_at) as run_date from previous_mapping),
        offers as (
            select offer_id, item_id, offer_product_id, offer_creation_date
            from `{{ bigquery_analytics_dataset }}.global_offer`
            qualify
                row_number() over (partition by offer_id order by performer desc) = 1
        ),
        embeddings as (
            select distinct item_id
            from
                `{{ bigquery_ml_semantic_embedding_dataset }}.all_items_offer_names_128`
        ),
        candidates as (
            select distinct item_id
            from
                `{{ bigquery_tmp_dataset }}.{{ ts_nodash }}_{{ params.input_candidates_table }}`
        ),
        preserved as (
            select distinct offer_id
            from
                `{{ bigquery_tmp_dataset }}.{{ ts_nodash }}_{{ params.preserved_links_table }}`
        ),
        departures as (
            select
                pm.link_method,
                case
                    when o.offer_id is null
                    then 'deleted'
                    when o.offer_product_id is not null
                    then 'got_product'
                    when o.item_id like 'event-%'
                    then 'event'
                    when p.offer_id is not null
                    then 'preserved'
                    when e.item_id is null
                    then 'no_embedding'
                    else 'other'
                end as reason
            from previous_mapping pm
            left join offers o on o.offer_id = pm.offer_id
            left join preserved p on p.offer_id = pm.offer_id
            left join embeddings e on e.item_id = o.item_id
            left join candidates c on c.item_id = concat('offer-', pm.offer_id)
            where c.item_id is null
        ),
        new_not_entered as (
            select cast(null as string) as link_method, 'new_not_entered' as reason
            from offers o
            cross join previous_run pr
            left join previous_mapping pm on pm.offer_id = o.offer_id
            left join candidates c on c.item_id = concat('offer-', o.offer_id)
            where
                o.offer_product_id is null
                and o.item_id not like 'event-%'
                and date(o.offer_creation_date) > pr.run_date
                and pm.offer_id is null
                and c.item_id is null
        )
    -- members: the report's generic name (offers at the item level).
    select link_method, reason, count(*) as members
    from
        (
            select *
            from departures
            union all
            select *
            from new_not_entered
        )
    group by link_method, reason
{% else %}
    select
        cast(null as string) as link_method,
        cast(null as string) as reason,
        cast(null as int64) as members
    limit 0
{% endif %}
