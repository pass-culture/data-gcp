{{
    config(
        materialized="table",
        partition_by={"field": "event_date", "data_type": "date"},
        cluster_by=["user_id"],
    )
}}

-- Two-tower training clicks with user and item features valued at the date of
-- each click (computed only from data before it), instead of the training day.
-- Same clicks as ml_reco__training_data_click; its item content features
-- (category, names, rayons, author, performer) are kept, being stable.
-- Read by the algo_training_two_towers DAG with input_type = click_v2.
-- Item semantic embeddings (embedding-gemma-300m, offer names and metadata) are
-- cut to their first 128 dimensions (Matryoshka); the training job keeps the
-- same 128, L2-normalises them and projects them. Empty when an item has none.
-- Booleans are cast to int64 and the credit ratio to an integer percentage:
-- the training job takes "int", "string" and "text" features only.
select
    clicks.event_date,
    clicks.user_id,
    clicks.item_id,
    clicks.event_hour,
    clicks.event_day,
    clicks.event_month,
    -- user, at date
    user_at_date.user_age,
    user_at_date.user_account_days,
    user_at_date.user_active_days,
    user_at_date.user_civility,
    user_at_date.user_activity,
    user_at_date.user_department_code,
    user_at_date.user_density_label,
    user_at_date.booking_cnt,
    user_at_date.favorite_cnt,
    user_at_date.consult_cnt,
    user_at_date.user_remaining_credit,
    user_at_date.user_active_deposit_amount,
    -- item content, stable
    clicks.offer_category_id,
    clicks.offer_subcategory_id,
    clicks.item_names,
    clicks.item_descriptions,
    clicks.item_rayons,
    clicks.item_author,
    clicks.item_performer,
    offer_names_embedding.all_items_offer_names_embedding_128
    as item_offer_names_embedding,
    -- item, at date
    item_at_date.item_booking_cnt,
    item_at_date.item_booking_7d,
    item_at_date.item_booking_28d,
    item_at_date.item_consult_28d,
    item_at_date.item_favorite_28d,
    item_at_date.item_age_days,
    item_at_date.work_age_days,
    item_at_date.n_bookable_offers,
    item_at_date.min_price,
    cast(
        round(100 * user_at_date.user_remaining_credit_ratio) as int64
    ) as user_remaining_credit_pct,
    cast(user_at_date.user_is_in_qpv as int64) as user_is_in_qpv,
    cast(user_at_date.has_active_deposit as int64) as has_active_deposit,
    cast(user_at_date.has_had_deposit as int64) as has_had_deposit,
    cast(user_at_date.has_profile_address as int64) as has_profile_address,
    cast(item_at_date.has_release_date as int64) as has_release_date,
    cast(item_at_date.has_bookable_offer as int64) as has_bookable_offer,
    cast(item_at_date.is_free as int64) as is_free,
    cast(item_at_date.has_availability_history as int64) as has_availability_history,
    array_slice(
        metadata_embedding.all_items_metadata_embedding, 0, 127
    ) as item_metadata_embedding
from {{ ref("ml_reco__training_data_click") }} as clicks
inner join
    {{ ref("ml_reco__training_data_user_feature_at_date") }} as user_at_date
    on clicks.user_id = user_at_date.user_id
    and clicks.event_date = user_at_date.event_date
inner join
    {{ ref("ml_reco__training_data_item_feature_at_date") }} as item_at_date
    on clicks.item_id = item_at_date.item_id
    and clicks.event_date = item_at_date.event_date
left join
    {{ ref("ml_semantic_embedding__all_items_offer_names_128") }}
    as offer_names_embedding
    on clicks.item_id = offer_names_embedding.item_id
left join
    {{ ref("ml_semantic_embedding__all_items_metadata") }} as metadata_embedding
    on clicks.item_id = metadata_embedding.item_id
