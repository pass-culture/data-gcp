{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        materialized="table",
        tags=["exclude_ci"],
    )
}}

with
    -- The population is the applicative user table, without an age, activity,
    -- beneficiary, or embedding-availability filter.
    users as (
        select distinct cast(user_id as string) as user_id
        from {{ source("raw", "applicative_database_user") }}
        where user_id is not null and cast(user_id as string) != ""
    ),

    tower_ranked as (
        select
            user_id,
            user_embedding,
            train_date,
            mlflow_run_id,
            count(*) over (partition by user_id) as row_count,
            countif(train_date is null) over (partition by user_id) as undated_count,
            count(*) over (partition by user_id, train_date) as same_date_count,
            row_number() over (
                partition by user_id order by train_date desc nulls last
            ) as row_num
        from {{ source("ml_preproc", "two_tower_user_embedding_history") }}
        where user_id is not null and user_id != ""
    ),

    tower as (
        select
            *,
            case
                when undated_count > 0 and row_count > 1
                then "ambiguous_date"
                when same_date_count > 1
                then "duplicate_latest_date"
                when user_embedding is null or array_length(user_embedding) = 0
                then "empty_embedding"
                when
                    exists (
                        select 1
                        from unnest(user_embedding) as component
                        where
                            component is null or is_nan(component) or is_inf(component)
                    )
                then "invalid_embedding"
                else "valid"
            end as embedding_status
        from tower_ranked
        where row_num = 1
    ),

    semantic as (
        select
            user_id,
            count(*) as row_count,
            array_agg(
                struct(
                    semantic_embedding_last_5,
                    selected_interaction_count,
                    unordered_interaction_count,
                    invalid_embedding_count,
                    latest_interaction_timestamp,
                    oldest_embedding_date,
                    newest_embedding_date
                )
                limit 1
            )[offset(0)] as history
        from {{ ref("int_pcreco__mab_semantic_history") }}
        group by user_id
    ),

    semantic_features as (
        select
            *,
            case
                when row_count != 1
                then "duplicate"
                when
                    history.selected_interaction_count is null
                    or history.unordered_interaction_count is null
                    or history.invalid_embedding_count is null
                then "incomplete_diagnostics"
                when history.unordered_interaction_count != 0
                then "unknown_timestamp"
                when history.selected_interaction_count != 5
                then "non_five_history"
                when history.invalid_embedding_count != 0
                then "invalid_embedding"
                when coalesce(array_length(history.semantic_embedding_last_5), 0) != 128
                then "invalid_vector"
                when
                    exists (
                        select 1
                        from unnest(history.semantic_embedding_last_5) as component
                        where
                            component is null or is_nan(component) or is_inf(component)
                    )
                then "invalid_vector"
                else "valid"
            end as embedding_status
        from semantic
    ),

    offer_metadata as (
        select
            offer_id,
            count(*) as row_count,
            array_agg(
                struct(
                    offer_category_id,
                    offer_subcategory_id,
                    venue_type_label,
                    date(offer_updated_date) as offer_updated_date
                )
                limit 1
            )[offset(0)] as metadata
        from {{ ref("int_global__offer") }}
        where offer_id is not null
        group by offer_id
    ),

    diversity_events as (
        select
            interaction.user_id,
            interaction.event_timestamp,
            interaction.item_id,
            offer_metadata.row_count as offer_row_count,
            offer_metadata.metadata as metadata
        from {{ ref("int_pcreco__mab_user_interaction") }} as interaction
        left join offer_metadata on interaction.offer_id = offer_metadata.offer_id
        where
            interaction.user_id is not null
            and interaction.user_id != ""
            and interaction.event_name in ("ConsultOffer", "BookingConfirmation")
            and interaction.event_date <= date("{{ ds() }}")
            and (
                interaction.event_timestamp is null
                or (
                    interaction.event_timestamp
                    >= timestamp_sub(timestamp(date("{{ ds() }}")), interval 90 day)
                    and interaction.event_timestamp < timestamp(date("{{ ds() }}"))
                )
            )
    ),

    diversity_quality as (
        select
            user_id,
            countif(event_timestamp is not null) as interaction_count,
            countif(event_timestamp is null) as unknown_timestamp_count,
            countif(
                event_timestamp is not null
                and (
                    nullif(trim(item_id), "") is null
                    or coalesce(offer_row_count, 0) != 1
                    or nullif(trim(metadata.offer_category_id), "") is null
                    or nullif(trim(metadata.offer_subcategory_id), "") is null
                    or nullif(trim(metadata.venue_type_label), "") is null
                )
            ) as incomplete_interaction_count,
            countif(
                event_timestamp is not null
                and offer_row_count = 1
                and metadata.offer_updated_date is null
            ) as unknown_offer_update_date_count,
            max(event_timestamp) as latest_interaction_timestamp,
            min(
                if(offer_row_count = 1, metadata.offer_updated_date, null)
            ) as oldest_offer_update_date,
            max(
                if(offer_row_count = 1, metadata.offer_updated_date, null)
            ) as newest_offer_update_date
        from diversity_events
        group by user_id
    ),

    diversity_keys as (
        select distinct user_id, concat("category:", metadata.offer_category_id) as key
        from diversity_events
        where
            event_timestamp is not null
            and offer_row_count = 1
            and nullif(trim(metadata.offer_category_id), "") is not null
        union distinct
        select distinct
            user_id, concat("subcategory:", metadata.offer_subcategory_id) as key
        from diversity_events
        where
            event_timestamp is not null
            and offer_row_count = 1
            and nullif(trim(metadata.offer_subcategory_id), "") is not null
        union distinct
        select distinct user_id, concat("venue_type:", metadata.venue_type_label) as key
        from diversity_events
        where
            event_timestamp is not null
            and offer_row_count = 1
            and nullif(trim(metadata.venue_type_label), "") is not null
    ),

    diversity as (
        select
            user_id,
            count(*) as dimension_value_count,
            json_object(
                array_agg(key order by key), array_agg(cast(1 as float64) order by key)
            ) as state
        from diversity_keys
        group by user_id
    )

select
    users.user_id,
    timestamp(date("{{ ds() }}")) as feature_as_of_timestamp,
    if(
        tower.embedding_status = "valid", tower.user_embedding, null
    ) as two_tower_embedding,
    coalesce(tower.embedding_status, "missing") as two_tower_status,
    if(
        tower.embedding_status in ("valid", "empty_embedding", "invalid_embedding"),
        tower.train_date,
        null
    ) as two_tower_train_date,
    if(
        tower.embedding_status in ("valid", "empty_embedding", "invalid_embedding"),
        tower.mlflow_run_id,
        null
    ) as two_tower_mlflow_run_id,
    tower.train_date as two_tower_latest_dated_train_date,
    coalesce(tower.undated_count, 0) as two_tower_undated_row_count,
    if(
        tower.embedding_status in ("valid", "empty_embedding", "invalid_embedding"),
        date_diff(date("{{ ds() }}"), tower.train_date, day),
        null
    ) as two_tower_age_days,
    if(
        tower.embedding_status = "valid", array_length(tower.user_embedding), null
    ) as two_tower_embedding_dimension,
    if(
        semantic.embedding_status = "valid",
        semantic.history.semantic_embedding_last_5,
        null
    ) as semantic_embedding_last_5,
    coalesce(semantic.embedding_status, "missing") as semantic_status,
    coalesce(semantic.row_count, 0) as semantic_row_count,
    if(
        semantic.row_count = 1, semantic.history.selected_interaction_count, null
    ) as semantic_selected_interaction_count,
    if(
        semantic.row_count = 1, semantic.history.unordered_interaction_count, null
    ) as semantic_unordered_interaction_count,
    if(
        semantic.row_count = 1, semantic.history.invalid_embedding_count, null
    ) as semantic_invalid_embedding_count,
    if(
        semantic.row_count = 1, semantic.history.latest_interaction_timestamp, null
    ) as semantic_latest_interaction_timestamp,
    if(
        semantic.row_count = 1, semantic.history.oldest_embedding_date, null
    ) as semantic_oldest_embedding_date,
    if(
        semantic.row_count = 1, semantic.history.newest_embedding_date, null
    ) as semantic_newest_embedding_date,
    if(
        diversity_quality.interaction_count > 0
        and diversity_quality.unknown_timestamp_count = 0
        and diversity_quality.incomplete_interaction_count = 0,
        diversity.state,
        null
    ) as diversity_state,
    case
        when coalesce(diversity_quality.unknown_timestamp_count, 0) > 0
        then "unknown_timestamp"
        when coalesce(diversity_quality.incomplete_interaction_count, 0) > 0
        then "incomplete_metadata"
        when coalesce(diversity_quality.interaction_count, 0) = 0
        then "missing_history"
        else "valid"
    end as diversity_status,
    coalesce(diversity_quality.interaction_count, 0) as diversity_interaction_count,
    coalesce(
        diversity_quality.unknown_timestamp_count, 0
    ) as diversity_unknown_timestamp_count,
    coalesce(
        diversity_quality.incomplete_interaction_count, 0
    ) as diversity_incomplete_interaction_count,
    coalesce(
        diversity_quality.unknown_offer_update_date_count, 0
    ) as diversity_unknown_offer_update_date_count,
    coalesce(diversity.dimension_value_count, 0) as diversity_dimension_value_count,
    diversity_quality.latest_interaction_timestamp
    as diversity_latest_interaction_timestamp,
    diversity_quality.oldest_offer_update_date as diversity_oldest_offer_update_date,
    diversity_quality.newest_offer_update_date as diversity_newest_offer_update_date
from users
left join tower using (user_id)
left join semantic_features as semantic using (user_id)
left join diversity_quality using (user_id)
left join diversity using (user_id)
