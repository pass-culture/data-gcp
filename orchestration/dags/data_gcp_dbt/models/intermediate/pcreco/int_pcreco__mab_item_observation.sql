{{
    config(
        materialized="view",
    )
}}

-- Attribution evidence only. This deliberately does not choose between repeated
-- ViewItem/ConsultOffer events or produce a reward. Those decisions and the
-- source timestamp semantics must be validated before this can feed training.
with
    displayed_decisions as (
        select
            event_date,
            reco_call_id,
            user_id,
            item_id,
            reco_origin_request_type,
            offer_id,
            offer_display_order,
            scorer_ranking_model_version,
            context,
            event_created_at as sink_event_timestamp
        from {{ ref("int_pcreco__past_offer_context_sink") }}
        where
            reco_call_id is not null
            and item_id is not null
            and event_date >= date_sub(current_date(), interval 60 day)
    ),

    view_item_evidence as (
        select
            reco_call_id,
            viewed_item_id as item_id,
            count(*) as view_item_event_count,
            countif(item_displayed_timestamp is null) as null_display_timestamp_count,
            array_agg(
                item_displayed_timestamp ignore nulls order by item_displayed_timestamp
            ) as item_displayed_timestamps
        from {{ ref("int_firebase__native_daily_item_viewed") }}
        where
            reco_call_id is not null
            and viewed_item_id is not null
            and event_date >= date_sub(current_date(), interval 60 day)
        group by reco_call_id, item_id
    ),

    offer_item_mapping as (
        select distinct offer_id, item_id
        from {{ ref("int_applicative__offer_item_id") }}
        where offer_id is not null and item_id is not null
    ),

    consult_offer_evidence as (
        select
            native_event.reco_call_id,
            item_mapping.item_id,
            count(*) as consult_offer_event_count,
            array_agg(
                struct(
                    native_event.event_timestamp as event_timestamp,
                    native_event.offer_id as offer_id,
                    native_event.user_id as user_id
                )
                order by native_event.event_timestamp
            ) as consult_offer_events
        from {{ ref("int_firebase__native_event") }} as native_event
        inner join
            offer_item_mapping as item_mapping
            on native_event.offer_id = item_mapping.offer_id
        where
            native_event.event_name = "ConsultOffer"
            and native_event.reco_call_id is not null
            and item_mapping.item_id is not null
            and native_event.event_date >= date_sub(current_date(), interval 60 day)
        group by native_event.reco_call_id, item_mapping.item_id
    )

select
    decision.event_date,
    decision.reco_call_id,
    decision.user_id,
    decision.item_id,
    decision.reco_origin_request_type,
    decision.offer_id,
    decision.offer_display_order,
    decision.scorer_ranking_model_version,
    decision.context,
    decision.sink_event_timestamp,
    coalesce(view_item.view_item_event_count, 0) > 0 as view_item,
    coalesce(view_item.view_item_event_count, 0) as view_item_event_count,
    coalesce(view_item.null_display_timestamp_count, 0) as null_display_timestamp_count,
    view_item.item_displayed_timestamps,
    coalesce(consult_offer.consult_offer_event_count, 0) > 0 as consult_offer,
    coalesce(consult_offer.consult_offer_event_count, 0) as consult_offer_event_count,
    consult_offer.consult_offer_events
from displayed_decisions as decision
left join
    view_item_evidence as view_item
    on decision.reco_call_id = view_item.reco_call_id
    and decision.item_id = view_item.item_id
left join
    consult_offer_evidence as consult_offer
    on decision.reco_call_id = consult_offer.reco_call_id
    and decision.item_id = consult_offer.item_id
