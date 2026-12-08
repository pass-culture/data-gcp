-- Two-tower test split.
-- params.cutoff_evaluation: clicks from the cutoff T on, of the other half of the
-- users (hash), cold users and items included. Otherwise: the existing split
-- (recommendation_test_data.sql).
{% if params.cutoff_evaluation %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
    where
        event_date >= (
            select max(cutoff_date)
            from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
        )
        and mod(abs(farm_fingerprint(user_id)), 2) = 1
{% else %} {% include "dependencies/training_data/sql/recommendation_test_data.sql" %}
{% endif %}
