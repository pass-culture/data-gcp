-- Candidates pool: offers without a backend product, events excluded, and not
-- in this run's preserved links (tmp_<env>.<ts_nodash>_preserved_links, built
-- by linkage_preserved_links.sql). Offers already linked by a method that is
-- recomputed stay in the pool and are linked again.
-- Every candidate is sent as offer-<offer_id>, whatever its current item_id
-- (product-*, item_cluster_*...). Its embedding is the one of its current
-- item_id, so a recomputed link starts its search from the current item.
-- previous_link_method, previous_linked_at and is_new_offer are read by the
-- report step only (jobs/ml_jobs/item_linkage/docs/design/observability.md):
-- the workflow that linked the offer in the previous mapping (an id prefix does
-- not say it: EAN creates product-* and ean-* ids), the date it was linked to
-- its current item, and whether it was created after the previous run (the
-- latest linked_at of the previous mapping).
with
    previous_mapping as (
        select offer_id, link_method, linked_at
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
        qualify
            row_number() over (
                partition by offer_id order by linked_at desc, item_id desc
            )
            = 1
    ),
    previous_run as (
        select max(linked_at) as run_date
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
    ),
    offers as (
        select
            go.item_id as raw_item_id,
            concat('offer-', go.offer_id) as item_id,
            go.offer_id,
            go.offer_name,
            go.offer_description,
            go.performer,
            go.offer_subcategory_id,
            date(go.offer_creation_date) as offer_creation_date
        from `{{ bigquery_analytics_dataset }}.global_offer` go
        left join
            `{{ bigquery_tmp_dataset }}.{{ ts_nodash }}_{{ params.preserved_links_table }}` pl
            on pl.offer_id = go.offer_id
        where
            go.offer_product_id is null
            and go.item_id not like 'event-%'
            and pl.offer_id is null
        qualify
            row_number() over (partition by go.offer_id order by go.performer desc) = 1
    ),
    bookings as (
        select bo.offer_id, sum(bo.booking_quantity) as booking_count
        from offers o
        join
            `{{ bigquery_analytics_dataset }}.global_booking` bo
            on bo.offer_id = o.offer_id
        group by 1
    ),
    candidates as (
        select
            o.item_id,
            o.raw_item_id as previous_item_id,
            ie.all_items_offer_names_embedding_128 as embedding,
            o.offer_name,
            o.offer_description,
            o.performer,
            o.offer_subcategory_id,
            b.booking_count,
            pm.link_method as previous_link_method,
            pm.linked_at as previous_linked_at,
            coalesce(
                o.offer_creation_date > pr.run_date, pr.run_date is null
            ) as is_new_offer
        from offers o
        inner join
            `{{ bigquery_ml_semantic_embedding_dataset }}.all_items_offer_names_128` ie
            on ie.item_id = o.raw_item_id
        left join bookings b on b.offer_id = o.offer_id
        left join previous_mapping pm on pm.offer_id = o.offer_id
        cross join previous_run pr
    )
select *
from candidates
