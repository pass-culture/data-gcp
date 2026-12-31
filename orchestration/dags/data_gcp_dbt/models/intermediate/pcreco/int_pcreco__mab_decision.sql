{{
    config(
        enabled=var("mab_candidate_models_enabled", false),
        materialized="view",
        tags=["exclude_ci"],
    )
}}

with
    sink as (
        select
            date(timestamp) as event_date, to_json_string(jsonpayload.extra) as payload
        from {{ source("raw_legacy", "run_googleapis_com_stderr") }}
        where
            resource.type = "cloud_run_revision"
            and jsonpayload.extra.labels.event_type
            = "recommendation_past_offer_context_sink"
            and date(timestamp) >= date_sub(
                current_date(),
                interval {{ var("mab_decision_lookback_days", 120) }} day
            )
    ),

    parsed as (
        select
            event_date,
            json_value(payload, "$.reco_call_id") as reco_call_id,
            json_value(payload, "$.user_id") as user_id,
            json_value(payload, "$.item_id") as item_id,
            json_value(payload, "$.offer_id") as offer_id,
            safe_cast(json_value(payload, "$.rank_position") as int64) as rank_position,
            json_value(payload, "$.arm_id") as arm_id,
            json_value_array(payload, "$.eligible_arms") as eligible_arms,
            safe_cast(json_value(payload, "$.propensity") as float64) as propensity,
            safe.parse_json(
                json_query(payload, "$.selection_probabilities")
            ) as selection_probabilities,
            json_value(payload, "$.model_version") as model_version,
            safe_cast(
                json_value(payload, "$.timestamp") as timestamp
            ) as decision_timestamp,
            safe.parse_json(
                json_query(payload, "$.context_snapshot")
            ) as context_snapshot,
            json_value(payload, "$.decision_type") as decision_type,
            json_value(payload, "$.fallback_source") as fallback_source,
            json_value(payload, "$.fallback_reason") as fallback_reason,
            safe_cast(
                json_value(payload, "$.is_authenticated") as bool
            ) as is_authenticated
        from sink
        where json_value(payload, "$.context_extra_data.context") = "slot_allocation"
    ),

    probabilities as (
        select
            *,
            array(
                select as struct
                    arm,
                    safe_cast(
                        case
                            arm
                            when "user_based"
                            then json_value(selection_probabilities, "$.user_based")
                            when "gemma_vector_search"
                            then
                                json_value(
                                    selection_probabilities, "$.gemma_vector_search"
                                )
                            when "graph_embedding"
                            then
                                json_value(selection_probabilities, "$.graph_embedding")
                        end as float64
                    ) as probability
                from unnest(eligible_arms) as arm
            ) as eligible_probabilities
        from parsed
    ),

    checked as (
        select
            *,
            count(*) over (partition by reco_call_id, item_id) as decision_key_count,
            (
                select sum(probability) from unnest(eligible_probabilities)
            ) as probability_sum,
            (
                select countif(probability between 0 and 1)
                from unnest(eligible_probabilities)
            ) as valid_probability_count,
            (
                select max(probability)
                from unnest(eligible_probabilities)
                where arm = arm_id
            ) as selected_probability
        from probabilities
    )

select
    *,
    coalesce(
        decision_type = "bandit"
        and reco_call_id is not null
        and user_id is not null
        and item_id is not null
        and offer_id is not null
        and rank_position > 0
        and decision_timestamp is not null
        and decision_timestamp <= current_timestamp()
        and date(decision_timestamp) >= date_sub(
            current_date(), interval {{ var("mab_decision_lookback_days", 120) }} day
        )
        and model_version is not null
        and context_snapshot is not null
        and json_value(context_snapshot, "$.user_id") = user_id
        and safe_cast(json_value(context_snapshot, "$.rank_position") as int64)
        = rank_position
        and arm_id in ("user_based", "gemma_vector_search", "graph_embedding")
        and array_length(eligible_arms) > 0
        and (
            select count(distinct arm) = array_length(eligible_arms)
            from unnest(eligible_arms) as arm
        )
        and (
            select
                countif(
                    arm not in ("user_based", "gemma_vector_search", "graph_embedding")
                )
                = 0
            from unnest(eligible_arms) as arm
        )
        and arm_id in unnest(eligible_arms)
        and to_json_string(json_value_array(context_snapshot, "$.eligible_arms"))
        = to_json_string(eligible_arms)
        and array_length(json_keys(selection_probabilities, 1))
        = array_length(eligible_arms)
        and valid_probability_count = array_length(eligible_arms)
        and abs(probability_sum - 1) <= 0.000001
        and propensity > 0
        and propensity <= 1
        and abs(propensity - selected_probability) <= 0.000001
        and fallback_source is null
        and fallback_reason is null
        and decision_key_count = 1,
        false
    ) as is_complete_bandit_decision
from checked
