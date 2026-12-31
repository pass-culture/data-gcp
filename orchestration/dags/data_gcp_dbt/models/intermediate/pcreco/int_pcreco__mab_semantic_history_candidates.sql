{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        materialized="view",
        tags=["exclude_ci"],
    )
}}

-- This is evidence for an as-of snapshot, not a serving feature table. In
-- particular, do not filter out unmapped items before selecting five events.
with
    interactions as (
        select
            user_id,
            event_date,
            event_timestamp,
            event_name,
            item_id,
            offer_id,
            item_mapping_count,
            item_source
        from {{ ref("int_pcreco__mab_user_interaction") }}
        where
            user_id is not null
            and user_id != ""
            and event_date <= date("{{ ds() }}")
            and (
                event_timestamp < timestamp(date("{{ ds() }}"))
                or event_timestamp is null
            )
    ),

    ranked as (
        select
            *,
            countif(event_timestamp is null) over (
                partition by user_id
            ) as unordered_interaction_count,
            row_number() over (
                partition by user_id
                order by
                    event_timestamp desc nulls last,
                    event_name,
                    item_id,
                    offer_id,
                    item_source,
                    event_date,
                    item_mapping_count
            ) as history_rank
        from interactions
    )

select
    user_id,
    event_date,
    event_timestamp,
    event_name,
    item_id,
    offer_id,
    item_mapping_count,
    item_source,
    if(event_timestamp is null, null, history_rank) as history_rank,
    unordered_interaction_count
from ranked
where event_timestamp is null or history_rank <= 5
