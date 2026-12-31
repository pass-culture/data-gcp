{{ config(enabled=var("mab_candidate_models_enabled", false), severity="error") }}

select reco_call_id, item_id
from {{ ref("mrt_reco__mab_reward") }}
where
    (not view_item and reward is not null)
    or (not attribution_window_complete and reward is not null)
    or (
        view_item
        and attribution_window_complete
        and not consult_mappings_complete
        and reward is not null
    )
    or (
        reward is not null
        and (reward < 0 or reward > {{ var("w_click", 1) }} + {{ var("w_div", 1) }})
    )
    or (
        is_training_eligible
        and (
            decision_type != "bandit"
            or is_authenticated is not true
            or not is_complete_bandit_decision
            or not attribution_window_complete
            or not view_item
            or reward is null
        )
    )
