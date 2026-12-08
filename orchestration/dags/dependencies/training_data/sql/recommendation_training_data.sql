-- params.cutoff_evaluation: evaluation at a cutoff T (dbt macro
-- two_tower_eval_cutoff_date, carried by the cutoff_date of
-- ml_reco.two_tower_eval_user): train on the clicks of the event_day_number days
-- before T. Otherwise: the first 95 % of each user's clicks of the window.
{% if params.cutoff_evaluation %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
    where
        event_date < (
            select max(cutoff_date)
            from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
        )
        and event_date >= date_sub(
            (
                select max(cutoff_date)
                from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
            ),
            interval {{ params.event_day_number }} day
        )
{% else %}
    select *
    from
        (
            select
                *,
                row_number() over (
                    partition by user_id order by event_date
                ) as row_index,
                count(*) over (partition by user_id) as total
            from
                `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
            where
                event_date >= date_sub(
                    date("{{ ds }}"), interval {{ params.event_day_number }} day
                )
        )
    where row_index < {{ params.train_set_size }} * total or total = 1
{% endif %}
