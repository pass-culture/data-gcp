with
    offer_features as (
        select
            offer.offer_id,
            offer.item_id,
            offer.offer_category_id as category,
            offer.offer_subcategory_id as sub_category,
            offer.venue_type_label,
            case
                when subcategory.is_event
                then 'event'
                when
                    subcategory.online_offline_platform = 'ONLINE'
                    and not subcategory.is_event
                then 'digital'
                when
                    subcategory.online_offline_platform
                    in ('OFFLINE', 'ONLINE_OR_OFFLINE')
                    and not subcategory.is_event
                then 'physical'
            end as offer_format,
            case
                when offer.digital_goods then 'digital_venue' else offer.venue_id
            end as venue_id,
            coalesce(offer_metadata.offer_type_label, offer.venue_id) as extra_category
        from {{ ref("int_global__offer") }} as offer
        left join
            {{ ref("int_applicative__offer_metadata") }} as offer_metadata
            on offer.offer_id = offer_metadata.offer_id
        left join
            {{ source("raw_eu9", "subcategories") }} as subcategory
            on offer.offer_subcategory_id = subcategory.id
    ),

    consult_offer_events as (
        select
            native_event.event_date,
            native_event.event_timestamp,
            native_event.user_id,
            native_event.unique_session_id,
            native_event.reco_call_id,
            item_mapping.item_id,
            offer_features.category,
            offer_features.sub_category,
            offer_features.offer_format,
            offer_features.venue_id,
            offer_features.extra_category,
            offer_features.venue_type_label
        from {{ ref("int_firebase__native_event") }} as native_event
        inner join
            {{ ref("int_applicative__offer_item_id") }} as item_mapping
            on native_event.offer_id = item_mapping.offer_id
        left join offer_features on native_event.offer_id = offer_features.offer_id
        where
            native_event.event_name = 'ConsultOffer'
            and native_event.user_id is not null
            and native_event.offer_id is not null
            and native_event.event_date >= date_sub(current_date(), interval 24 month)
    ),

    feature_value_events as (
        select
            consult_offer_events.event_date,
            consult_offer_events.event_timestamp,
            consult_offer_events.user_id,
            consult_offer_events.unique_session_id,
            consult_offer_events.reco_call_id,
            consult_offer_events.item_id,
            feature.feature_name,
            feature.feature_value
        from consult_offer_events
        cross join
            unnest(
                [
                    struct('category' as feature_name, category as feature_value),
                    struct(
                        'sub_category' as feature_name, sub_category as feature_value
                    ),
                    struct('format' as feature_name, offer_format as feature_value),
                    struct('venue_id' as feature_name, venue_id as feature_value),
                    struct(
                        'extra_category' as feature_name,
                        extra_category as feature_value
                    ),
                    struct(
                        'venue_type_label' as feature_name,
                        venue_type_label as feature_value
                    )
                ]
            ) as feature
        where feature.feature_value is not null
    ),

    first_feature_values as (
        select
            *,
            row_number() over (
                partition by user_id, feature_name, feature_value
                order by event_timestamp, unique_session_id, reco_call_id, item_id
            ) as feature_value_rank
        from feature_value_events
    ),

    feature_diversification_scores as (
        select
            event_date,
            event_timestamp,
            user_id,
            unique_session_id,
            reco_call_id,
            item_id,
            count(
                distinct if(feature_value_rank = 1, feature_name, null)
            ) as diversification_score
        from first_feature_values
        group by
            event_date,
            event_timestamp,
            user_id,
            unique_session_id,
            reco_call_id,
            item_id
    ),

    scored_consult_offer_events as (
        select
            consult_offer_events.event_date,
            consult_offer_events.event_timestamp,
            consult_offer_events.user_id,
            consult_offer_events.unique_session_id,
            consult_offer_events.reco_call_id,
            consult_offer_events.item_id,
            coalesce(feature_scores.diversification_score, 0) as diversification_score
        from consult_offer_events
        left join
            feature_diversification_scores as feature_scores
            on consult_offer_events.event_date = feature_scores.event_date
            and consult_offer_events.event_timestamp = feature_scores.event_timestamp
            and consult_offer_events.user_id = feature_scores.user_id
            and consult_offer_events.unique_session_id
            is not distinct from feature_scores.unique_session_id
            and consult_offer_events.reco_call_id
            is not distinct from feature_scores.reco_call_id
            and consult_offer_events.item_id = feature_scores.item_id
    ),

    view_item_events as (
        select reco_call_id, viewed_item_id as item_id, item_displayed_timestamp
        from {{ ref("int_firebase__native_daily_item_viewed") }}
        where
            reco_call_id is not null
            and viewed_item_id is not null
            and event_date >= date_sub(current_date(), interval 24 month)
        qualify
            row_number() over (
                partition by reco_call_id, viewed_item_id
                order by item_displayed_timestamp is null, item_displayed_timestamp
            )
            = 1
    ),

    displayed_items as (
        select
            playlist.event_date,
            playlist.reco_call_id,
            playlist.user_id,
            playlist.item_id,
            playlist.offer_id,
            playlist.scorer_ranking_model_version as model_version,
            playlist.context,
            view_item_events.item_displayed_timestamp,
            safe_cast(playlist.offer_display_order as int64) as rank_position
        from {{ ref("int_pcreco__past_offer_context_sink") }} as playlist
        inner join
            view_item_events
            on playlist.reco_call_id = view_item_events.reco_call_id
            and playlist.item_id = view_item_events.item_id
        where playlist.event_date >= date_sub(current_date(), interval 60 day)
    ),

    attributed_consult_offers as (
        select
            displayed_items.reco_call_id,
            displayed_items.item_id,
            min(consult_offer.event_timestamp) as consult_offer_timestamp,
            max(consult_offer.diversification_score) as diversification_score
        from displayed_items
        inner join
            scored_consult_offer_events as consult_offer
            on displayed_items.reco_call_id = consult_offer.reco_call_id
            and displayed_items.item_id = consult_offer.item_id
            and displayed_items.item_displayed_timestamp
            <= consult_offer.event_timestamp
            and consult_offer.event_timestamp
            < timestamp_add(displayed_items.item_displayed_timestamp, interval 24 hour)
        where displayed_items.item_displayed_timestamp is not null
        group by displayed_items.reco_call_id, displayed_items.item_id
    )

select
    displayed_items.event_date,
    displayed_items.reco_call_id,
    displayed_items.user_id,
    displayed_items.item_id,
    displayed_items.offer_id,
    displayed_items.rank_position,
    displayed_items.model_version,
    displayed_items.context,
    displayed_items.item_displayed_timestamp,
    cast(1 as int64) as view_item,
    attributed_consult_offers.consult_offer_timestamp,
    case
        when displayed_items.item_displayed_timestamp is null
        then cast(null as bool)
        else attributed_consult_offers.consult_offer_timestamp is not null
    end as consult_offer,
    case
        when displayed_items.item_displayed_timestamp is null
        then cast(null as int64)
        else coalesce(attributed_consult_offers.diversification_score, 0)
    end as diversification_score
from displayed_items
left join
    attributed_consult_offers
    on displayed_items.reco_call_id = attributed_consult_offers.reco_call_id
    and displayed_items.item_id = attributed_consult_offers.item_id
