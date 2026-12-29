-- Candidates pool: offers without a backend product, events excluded, and not
-- in this run's preserved links (tmp_<env>.<ts_nodash>_preserved_links, built
-- by linkage_preserved_links.sql). Offers already linked by a method that is
-- recomputed stay in the pool and are linked again.
-- Every candidate is sent as offer-<offer_id>, whatever its current item_id
-- (product-*, item_cluster_*...). Its embedding is the one of its current
-- item_id, so a recomputed link starts its search from the current item.
with
    offers as (
        select
            go.item_id as raw_item_id,
            concat('offer-', go.offer_id) as item_id,
            go.offer_id,
            go.offer_name,
            go.offer_description,
            go.performer,
            go.offer_subcategory_id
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
            b.booking_count
        from offers o
        inner join
            `{{ bigquery_ml_semantic_embedding_dataset }}.all_items_offer_names_128` ie
            on ie.item_id = o.raw_item_id
        left join bookings b on b.offer_id = o.offer_id
    )
select *
from candidates
