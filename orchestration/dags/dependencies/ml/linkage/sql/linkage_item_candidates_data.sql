-- Candidates pool: offers without a backend product, events excluded.
-- Offers already linked stay in the pool and are linked again (idempotent if
-- nothing changed), unless their link_method is listed in
-- params.preserved_link_methods: those keep their link and are left out.
-- When params.identifier_linkage is 'live', offers with an identifier link
-- (sandbox.linked_identifier) are flagged is_identifier_anchor: their item is
-- decided by the identifier, so they skip the product workflow, but they join
-- the offer workflow as anchors, so the clusters they fall in can take their
-- item (identifier_cluster in build_mapping.sql). Otherwise the flag is false.
-- Every candidate is sent as offer-<offer_id>, whatever its current item_id
-- (product-*, item_cluster_*, ean-*...).
with
    offers as (
        select
            go.item_id as raw_item_id,
            concat('offer-', go.offer_id) as item_id,
            go.offer_id,
            go.offer_name,
            go.offer_description,
            go.performer,
            go.offer_subcategory_id,
            {% if params.identifier_linkage == "live" %}
                li.offer_id is not null as is_identifier_anchor
            {% else %} false as is_identifier_anchor
            {% endif %}
        from `{{ bigquery_analytics_dataset }}.global_offer` go
        left join
            `{{ params.ml_linkage_dataset }}.item_offer_mapping` prev
            on prev.offer_id = go.offer_id
        {% if params.identifier_linkage == "live" %}
            left join
                `{{ bigquery_sandbox_dataset }}.linked_identifier` li
                on li.offer_id = cast(go.offer_id as string)
        {% endif %}
        where
            go.offer_product_id is null
            and go.item_id not like 'event-%'
            and (
                prev.link_method is null
                or prev.link_method not in unnest(
                    array<string> {{ params.preserved_link_methods | tojson }}
                )
            )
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
            ie.all_items_offer_names_embedding_128 as embedding,
            o.offer_name,
            o.offer_description,
            o.performer,
            o.offer_subcategory_id,
            o.is_identifier_anchor,
            b.booking_count
        from offers o
        inner join
            `{{ bigquery_ml_semantic_embedding_dataset }}.all_items_offer_names_128` ie
            on ie.item_id = o.raw_item_id
        left join bookings b on b.offer_id = o.offer_id
    )
select *
from candidates
