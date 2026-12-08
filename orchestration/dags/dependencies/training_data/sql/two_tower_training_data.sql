-- Two-tower training split.
-- params.cutoff_evaluation: evaluation at a cutoff T (dbt macro
-- two_tower_eval_cutoff_date, carried by the cutoff_date of
-- ml_reco.two_tower_eval_user): train on the clicks of the event_day_number days
-- before T. Otherwise: the existing split (recommendation_training_data.sql).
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
    {% include "dependencies/training_data/sql/recommendation_training_data.sql" %}
{% endif %}
