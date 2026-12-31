{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        tags=["exclude_ci"],
        severity="error",
    )
}}

select user_id
from {{ ref("ml_feat__mab_user_features") }}
where
    (two_tower_status = "valid" and coalesce(array_length(two_tower_embedding), 0) = 0)
    or (
        two_tower_status != "valid"
        and coalesce(array_length(two_tower_embedding), 0) > 0
    )
    or (
        semantic_status = "valid"
        and coalesce(array_length(semantic_embedding_last_5), 0) = 0
    )
    or (
        semantic_status != "valid"
        and coalesce(array_length(semantic_embedding_last_5), 0) > 0
    )
    or (diversity_status = "valid" and diversity_state is null)
    or (diversity_status != "valid" and diversity_state is not null)
    or (
        diversity_state is not null
        and (
            diversity_interaction_count = 0
            or diversity_unknown_timestamp_count != 0
            or diversity_incomplete_interaction_count != 0
            or array_length(json_keys(diversity_state))
            != diversity_dimension_value_count
        )
    )
    or (
        diversity_state is null
        and diversity_interaction_count > 0
        and diversity_unknown_timestamp_count = 0
        and diversity_incomplete_interaction_count = 0
    )
