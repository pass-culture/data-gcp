{{
    config(
        enabled=var("mab_user_interaction_enabled", false),
        materialized="view",
        tags=["exclude_ci"],
    )
}}

with
    embeddings as (
        select
            item_id,
            count(*) as embedding_row_count,
            array_agg(
                struct(
                    all_items_metadata_embedding_128 as vector,
                    embedding_date as embedding_date
                )
                limit 1
            )[offset(0)] as embedding
        from {{ ref("ml_semantic_embedding__all_items_metadata_128") }}
        where item_id is not null
        group by item_id
    ),

    candidates as (
        select
            history.*,
            embeddings.embedding_row_count,
            embeddings.embedding.vector as vector,
            embeddings.embedding.embedding_date as embedding_date,
            coalesce(
                history.history_rank is not null
                and embeddings.embedding_row_count = 1
                and array_length(embeddings.embedding.vector) = 128
                and not exists (
                    select 1
                    from unnest(embeddings.embedding.vector) as component
                    where component is null or is_nan(component) or is_inf(component)
                ),
                false
            ) as has_valid_embedding
        from {{ ref("int_pcreco__mab_semantic_history_candidates") }} as history
        left join embeddings on history.item_id = embeddings.item_id
    ),

    summary as (
        select
            user_id,
            max(unordered_interaction_count) as unordered_interaction_count,
            countif(history_rank is not null) as selected_interaction_count,
            countif(
                history_rank is not null and not has_valid_embedding
            ) as invalid_embedding_count,
            max(event_timestamp) as latest_interaction_timestamp,
            min(if(has_valid_embedding, embedding_date, null)) as oldest_embedding_date,
            max(if(has_valid_embedding, embedding_date, null)) as newest_embedding_date
        from candidates
        group by user_id
    ),

    means as (
        select user_id, position, avg(component) as component
        from candidates, unnest(vector) as component
        with
        offset as position
        where has_valid_embedding
        group by user_id, position
    ),

    vectors as (
        select user_id, array_agg(component order by position) as vector
        from means
        group by user_id
    )

select
    summary.user_id,
    if(
        summary.unordered_interaction_count = 0
        and summary.selected_interaction_count = 5
        and summary.invalid_embedding_count = 0,
        vectors.vector,
        cast(null as array<float64>)
    ) as semantic_embedding_last_5,
    summary.selected_interaction_count,
    summary.unordered_interaction_count,
    summary.invalid_embedding_count,
    summary.latest_interaction_timestamp,
    summary.oldest_embedding_date,
    summary.newest_embedding_date
from summary
left join vectors using (user_id)
