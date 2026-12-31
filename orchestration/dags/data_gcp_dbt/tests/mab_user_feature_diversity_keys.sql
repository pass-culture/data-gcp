{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        tags=["exclude_ci"],
        severity="error",
    )
}}

select features.user_id, key
from
    {{ ref("ml_feat__mab_user_features") }} as features,
    unnest(json_keys(features.diversity_state)) as key
where not regexp_contains(key, r'^"?(category:|subcategory:|venue_type:)')
