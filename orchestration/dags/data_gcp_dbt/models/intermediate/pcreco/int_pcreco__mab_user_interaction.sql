{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        materialized="view",
    )
}}

with
    events as (
        select
            event_date,
            event_timestamp,
            user_id,
            event_name,
            offer_id,
            item_id,
            item_index_list
        from {{ ref("int_firebase__native_event") }}
        where
            event_date >= date("0001-01-01")
            and event_name in ("ViewItem", "ConsultOffer", "BookingConfirmation")
    ),

    offer_item_mapping as (
        select
            offer_id,
            count(distinct item_id) as item_mapping_count,
            case when count(distinct item_id) = 1 then min(item_id) end as item_id
        from {{ ref("int_applicative__offer_item_id") }}
        where offer_id is not null and item_id is not null
        group by offer_id
    ),

    current_view_items as (
        select
            event_date,
            event_timestamp,
            user_id,
            event_name,
            item_id,
            cast(null as string) as offer_id,
            cast(null as int64) as item_mapping_count,
            "single_item" as item_source
        from events
        where event_name = "ViewItem" and item_id is not null
    ),

    legacy_view_items as (
        select
            event_date,
            event_timestamp,
            user_id,
            event_name,
            nullif(split(item_pair, ":")[safe_offset(1)], "") as item_id,
            cast(null as string) as offer_id,
            cast(null as int64) as item_mapping_count,
            "legacy_list" as item_source
        from
            events,
            unnest(
                if(
                    item_index_list is null,
                    [cast(null as string)],
                    split(item_index_list, ",")
                )
            ) as item_pair
        where event_name = "ViewItem" and item_id is null
    ),

    offer_interactions as (
        select
            events.event_date,
            events.event_timestamp,
            events.user_id,
            events.event_name,
            offer_item_mapping.item_id,
            events.offer_id,
            coalesce(offer_item_mapping.item_mapping_count, 0) as item_mapping_count,
            "offer_mapping" as item_source
        from events
        left join offer_item_mapping on events.offer_id = offer_item_mapping.offer_id
        where events.event_name in ("ConsultOffer", "BookingConfirmation")
    )

select *
from current_view_items
union all
select *
from legacy_view_items
union all
select *
from offer_interactions
