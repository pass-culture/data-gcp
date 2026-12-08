{{ config(materialized="table", cluster_by=["user_id"]) }}

-- Two-tower offline evaluation: the users who click from the cutoff T on (test
-- period), with their features valued at T (data strictly before T), in the
-- same columns as ml_reco__training_data_click_v2. The training job embeds them
-- with the user tower; T = macro two_tower_eval_cutoff_date (run date - 30 days).
select
    user_at_date.user_id,
    user_at_date.event_date as cutoff_date,
    {{ two_tower_v2_user_columns("user_at_date") }}
from {{ ref("ml_reco__training_data_user_feature_at_date") }} as user_at_date
where
    user_at_date.event_date = {{ two_tower_eval_cutoff_date() }}
    and user_at_date.user_id in (
        select clicks.user_id
        from {{ ref("ml_reco__two_tower_click_event") }} as clicks
        where clicks.event_date >= {{ two_tower_eval_cutoff_date() }}
    )
