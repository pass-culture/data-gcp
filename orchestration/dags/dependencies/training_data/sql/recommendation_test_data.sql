-- params.cutoff_evaluation: clicks from the cutoff T on, of the other half of the
-- users (hash), cold users and items included. Otherwise: the other random half
-- of the held-out pairs of known users and items.
{% if params.cutoff_evaluation %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
    where
        event_date >= (
            select max(cutoff_date)
            from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
        )
        and mod(abs(farm_fingerprint(user_id)), 2) = 1
{% else %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
    where
        event_date
        >= date_sub(date("{{ ds }}"), interval {{ params.event_day_number }} day)
        and user_id in (
            select distinct user_id
            from
                `{{ bigquery_tmp_dataset }}`.`{{ ts_nodash }}_recommendation_training_data`
        )
        and item_id in (
            select distinct item_id
            from
                `{{ bigquery_tmp_dataset }}`.`{{ ts_nodash }}_recommendation_training_data`
        )
        and (user_id, item_id) not in (
            select (user_id, item_id)
            from
                `{{ bigquery_tmp_dataset }}`.`{{ ts_nodash }}_recommendation_training_data`
        )
        and mod(abs(farm_fingerprint(concat(user_id, item_id, date("{{ ds }}")))), 2)
        = 1
{% endif %}
