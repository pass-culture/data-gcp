{{
    config(
        materialized="table",
        partition_by={"field": "event_date", "data_type": "date"},
        cluster_by=["user_id"],
    )
}}

-- Two-tower training clicks with user and item features valued at the date of
-- each click (computed only from data before it), instead of the training day.
-- Clicks of ml_reco__two_tower_click_event over two_tower_click_history_months
-- (default 25; ml_reco__training_data_click, v1, keeps 6); item content
-- features (category, names, rayons, author, performer) from
-- ml_reco__training_data_item_feature, being stable.
-- The item metadata embedding (embedding-gemma-300m) is not repeated on every
-- click: it is in ml_reco__two_tower_item_vector, one row per item, looked up by
-- item_id in the item tower.
-- Feature columns: macros two_tower_v2_user_columns / two_tower_v2_item_columns,
-- shared with the evaluation tables at the cutoff.
-- Read by the algo_training_two_towers DAG with input_type = click_v2.
select
    clicks.event_date,
    clicks.user_id,
    clicks.item_id,
    clicks.event_hour,
    clicks.event_day,
    clicks.event_month,
    {{ two_tower_v2_user_columns("user_at_date") }},
    {{ two_tower_v2_item_columns("item_at_date", "item_content") }}
from {{ ref("ml_reco__two_tower_click_event") }} as clicks
inner join
    {{ ref("ml_reco__training_data_item_feature") }} as item_content
    on clicks.item_id = item_content.item_id
inner join
    {{ ref("ml_reco__training_data_user_feature_at_date") }} as user_at_date
    on clicks.user_id = user_at_date.user_id
    and clicks.event_date = user_at_date.event_date
inner join
    {{ ref("ml_reco__training_data_item_feature_at_date") }} as item_at_date
    on clicks.item_id = item_at_date.item_id
    and clicks.event_date = item_at_date.event_date
where clicks.event_date >= {{ two_tower_click_window_start() }}
