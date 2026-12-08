{#
    Feature columns of the two-tower v2 training data, shared by
    ml_reco__training_data_click_v2 and the evaluation tables at the cutoff
    (ml_reco__two_tower_eval_user / _item), so both give the towers the same
    inputs. Booleans are cast to int64 and the credit ratio to a percentage: the
    training job takes "int", "string", "text" and "vector" features only.
#}
{%- macro two_tower_v2_user_columns(user_at_date) -%}
    {{ user_at_date }}.user_age,
    {{ user_at_date }}.user_account_days,
    {{ user_at_date }}.user_active_days,
    {{ user_at_date }}.user_civility,
    {{ user_at_date }}.user_activity,
    {{ user_at_date }}.user_department_code,
    {{ user_at_date }}.user_density_label,
    {{ user_at_date }}.booking_cnt,
    {{ user_at_date }}.favorite_cnt,
    {{ user_at_date }}.consult_cnt,
    {{ user_at_date }}.user_remaining_credit,
    {{ user_at_date }}.user_active_deposit_amount,
    cast(
        round(100 * {{ user_at_date }}.user_remaining_credit_ratio) as int64
    ) as user_remaining_credit_pct,
    cast({{ user_at_date }}.user_is_in_qpv as int64) as user_is_in_qpv,
    cast({{ user_at_date }}.has_active_deposit as int64) as has_active_deposit,
    cast({{ user_at_date }}.has_had_deposit as int64) as has_had_deposit,
    cast({{ user_at_date }}.has_profile_address as int64) as has_profile_address
{%- endmacro -%}

{#
    item_content: offer_category_id, offer_subcategory_id and the text features
    (ml_reco__training_data_click or ml_reco__training_data_item_feature);
    offer_names / metadata: the embedding-gemma tables, cut to 128 dimensions.
#}
{%- macro two_tower_v2_item_columns(
    item_at_date, item_content, offer_names, metadata
) -%}
    {{ item_content }}.offer_category_id,
    {{ item_content }}.offer_subcategory_id,
    {{ item_content }}.item_names,
    {{ item_content }}.item_descriptions,
    {{ item_content }}.item_rayons,
    {{ item_content }}.item_author,
    {{ item_content }}.item_performer,
    {{ offer_names }}.all_items_offer_names_embedding_128 as item_offer_names_embedding,
    array_slice(
        {{ metadata }}.all_items_metadata_embedding, 0, 127
    ) as item_metadata_embedding,
    {{ item_at_date }}.item_booking_cnt,
    {{ item_at_date }}.item_booking_7d,
    {{ item_at_date }}.item_booking_28d,
    {{ item_at_date }}.item_consult_28d,
    {{ item_at_date }}.item_favorite_28d,
    {{ item_at_date }}.item_age_days,
    {{ item_at_date }}.work_age_days,
    {{ item_at_date }}.n_bookable_offers,
    {{ item_at_date }}.min_price,
    cast({{ item_at_date }}.has_release_date as int64) as has_release_date,
    cast({{ item_at_date }}.has_bookable_offer as int64) as has_bookable_offer,
    cast({{ item_at_date }}.is_free as int64) as is_free,
    cast(
        {{ item_at_date }}.has_availability_history as int64
    ) as has_availability_history
{%- endmacro -%}
