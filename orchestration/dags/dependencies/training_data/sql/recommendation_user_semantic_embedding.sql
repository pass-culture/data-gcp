-- Mean Gemma vector of the items each training user clicked during the
-- history_day_number days before the training window, L2-normalized.
-- Taken before the window so that it never contains training or test clicks.
with
    user_history as (
        select
            clicks.user_id, item_embedding.all_items_metadata_embedding_128 as embedding
        from
            `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
            as clicks
        inner join
            `{{ bigquery_ml_semantic_embedding_dataset }}`.`all_items_metadata_128`
            as item_embedding
            on clicks.item_id = item_embedding.item_id
        where
            clicks.event_date
            < date_sub(date("{{ ds }}"), interval {{ params.event_day_number }} day)
            and clicks.event_date >= date_sub(
                date("{{ ds }}"),
                interval {{ params.event_day_number }}
                + {{ params.history_day_number }} day
            )
            and clicks.user_id in (
                select distinct user_id
                from
                    `{{ bigquery_tmp_dataset }}`.`{{ ts_nodash }}_recommendation_training_data`
            )
    ),

    mean_embedding as (
        select user_history.user_id, position, avg(dim) as dim
        from user_history, unnest(user_history.embedding) as dim
        with
        offset as position
        group by user_history.user_id, position
    ),

    norms as (
        select user_id, sqrt(sum(pow(dim, 2))) as norm
        from mean_embedding
        group by user_id
    )

select
    mean_embedding.user_id,
    array_agg(
        mean_embedding.dim / norms.norm order by mean_embedding.position
    ) as user_semantic_embedding
from mean_embedding
inner join norms on mean_embedding.user_id = norms.user_id
group by mean_embedding.user_id
