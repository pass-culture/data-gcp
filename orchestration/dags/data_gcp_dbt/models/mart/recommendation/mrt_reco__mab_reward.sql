{{
    config(
        enabled=var("mab_candidate_models_enabled", false),
        materialized="table",
        tags=["exclude_ci"],
    )
}}

with
    decisions as (select * from {{ ref("int_pcreco__mab_decision") }}),

    events as (
        select
            event_date,
            event_timestamp,
            event_name,
            user_id,
            reco_call_id,
            item_id,
            offer_id
        from {{ ref("int_firebase__native_event") }}
        where
            event_date >= date_sub(
                current_date(),
                interval {{ var("mab_decision_lookback_days", 120) + 91 }} day
            )
            and event_name in ("ViewItem", "ConsultOffer", "BookingConfirmation")
    ),

    offer_item_mapping as (
        select
            offer_id,
            count(distinct item_id) as item_mapping_count,
            if(count(distinct item_id) = 1, min(item_id), null) as item_id
        from {{ ref("int_applicative__offer_item_id") }}
        where offer_id is not null and item_id is not null
        group by offer_id
    ),

    offers as (
        select
            offer_id,
            count(*) as offer_row_count,
            if(count(*) = 1, min(offer_category_id), null) as offer_category_id,
            if(count(*) = 1, min(offer_subcategory_id), null) as offer_subcategory_id,
            if(count(*) = 1, min(venue_type_label), null) as venue_type_label
        from {{ ref("int_global__offer") }}
        where offer_id is not null
        group by offer_id
    ),

    history as (
        select
            event.event_date,
            event.user_id,
            event.event_timestamp,
            if(offer.offer_row_count = 1, offer.offer_id, null) as offer_id,
            offer.offer_category_id,
            offer.offer_subcategory_id,
            offer.venue_type_label
        from events as event
        left join offers as offer on event.offer_id = offer.offer_id
        where event.event_name in ("ConsultOffer", "BookingConfirmation")
    ),

    evidence as (
        select
            decision.*,
            coalesce(offer.offer_row_count = 1, false) as item_metadata_available,
            offer.offer_category_id,
            offer.offer_subcategory_id,
            offer.venue_type_label,
            exists (
                select 1
                from events as event
                where
                    event.event_name = "ViewItem"
                    and event.reco_call_id = decision.reco_call_id
                    and event.item_id = decision.item_id
                    and event.user_id = decision.user_id
                    and event.event_timestamp >= decision.decision_timestamp
                    and event.event_timestamp
                    <= timestamp_add(decision.decision_timestamp, interval 24 hour)
            ) as view_item,
            exists (
                select 1
                from events as event
                inner join
                    offer_item_mapping as mapping on event.offer_id = mapping.offer_id
                where
                    event.event_name = "ConsultOffer"
                    and event.reco_call_id = decision.reco_call_id
                    and mapping.item_id = decision.item_id
                    and event.user_id = decision.user_id
                    and event.event_timestamp >= decision.decision_timestamp
                    and event.event_timestamp
                    <= timestamp_add(decision.decision_timestamp, interval 24 hour)
            ) as consult_offer,
            not exists (
                select 1
                from events as event
                left join
                    offer_item_mapping as mapping on event.offer_id = mapping.offer_id
                where
                    event.event_name = "ConsultOffer"
                    and event.reco_call_id = decision.reco_call_id
                    and (event.user_id = decision.user_id or event.user_id is null)
                    and (
                        (
                            event.event_timestamp >= decision.decision_timestamp
                            and event.event_timestamp <= timestamp_add(
                                decision.decision_timestamp, interval 24 hour
                            )
                            and (
                                coalesce(mapping.item_mapping_count, 0) != 1
                                or (
                                    event.user_id is null
                                    and mapping.item_id = decision.item_id
                                )
                            )
                        )
                        or (
                            event.event_timestamp is null
                            and event.event_date
                            between date(decision.decision_timestamp) and date(
                                timestamp_add(
                                    decision.decision_timestamp, interval 24 hour
                                )
                            )
                        )
                    )
            ) as consult_mappings_complete,
            not exists (
                select 1
                from history
                where
                    history.user_id = decision.user_id
                    and (
                        (
                            (
                                history.offer_id is null
                                or (
                                    offer.offer_category_id is not null
                                    and history.offer_category_id is null
                                )
                                or (
                                    offer.offer_subcategory_id is not null
                                    and history.offer_subcategory_id is null
                                )
                                or (
                                    offer.venue_type_label is not null
                                    and history.venue_type_label is null
                                )
                            )
                            and history.event_timestamp >= timestamp_sub(
                                decision.decision_timestamp, interval 90 day
                            )
                            and history.event_timestamp < decision.decision_timestamp
                        )
                        or (
                            history.event_timestamp is null
                            and history.event_date between date(
                                timestamp_sub(
                                    decision.decision_timestamp, interval 90 day
                                )
                            ) and date(decision.decision_timestamp)
                        )
                    )
            ) as history_mappings_complete,
            if(
                offer.offer_category_id is null,
                null,
                if(
                    exists (
                        select 1
                        from history
                        where
                            history.user_id = decision.user_id
                            and history.offer_category_id = offer.offer_category_id
                            and history.event_timestamp >= timestamp_sub(
                                decision.decision_timestamp, interval 90 day
                            )
                            and history.event_timestamp < decision.decision_timestamp
                    ),
                    0,
                    1
                )
            ) as category_novelty,
            if(
                offer.offer_subcategory_id is null,
                null,
                if(
                    exists (
                        select 1
                        from history
                        where
                            history.user_id = decision.user_id
                            and history.offer_subcategory_id
                            = offer.offer_subcategory_id
                            and history.event_timestamp >= timestamp_sub(
                                decision.decision_timestamp, interval 90 day
                            )
                            and history.event_timestamp < decision.decision_timestamp
                    ),
                    0,
                    1
                )
            ) as subcategory_novelty,
            if(
                offer.venue_type_label is null,
                null,
                if(
                    exists (
                        select 1
                        from history
                        where
                            history.user_id = decision.user_id
                            and history.venue_type_label = offer.venue_type_label
                            and history.event_timestamp >= timestamp_sub(
                                decision.decision_timestamp, interval 90 day
                            )
                            and history.event_timestamp < decision.decision_timestamp
                    ),
                    0,
                    1
                )
            ) as venue_type_novelty
        from decisions as decision
        left join offers as offer on decision.offer_id = offer.offer_id
    ),

    scored as (
        select
            *,
            coalesce(
                safe_divide(
                    coalesce(category_novelty, 0)
                    + coalesce(subcategory_novelty, 0)
                    + coalesce(venue_type_novelty, 0),
                    cast(category_novelty is not null as int64)
                    + cast(subcategory_novelty is not null as int64)
                    + cast(venue_type_novelty is not null as int64)
                ),
                0
            ) as diversity_gain,
            current_timestamp() >= timestamp_add(
                decision_timestamp, interval 24 hour
            ) as attribution_window_complete
        from evidence
    )

select
    *,
    case
        when not attribution_window_complete or not view_item
        then null
        when not consult_mappings_complete
        then null
        when not consult_offer
        then 0
        when not item_metadata_available or not history_mappings_complete
        then null
        else {{ var("w_click", 1) }} + {{ var("w_div", 1) }} * diversity_gain
    end as reward,
    coalesce(
        is_complete_bandit_decision
        and is_authenticated is true
        and attribution_window_complete
        and view_item
        and item_metadata_available
        and consult_mappings_complete
        and history_mappings_complete
        and {{ "true" if var("mab_attribution_validated", false) else "false" }}
        and {{ "true" if var("mab_historical_metadata_validated", false) else "false" }},
        false
    ) as is_training_eligible
from scored
