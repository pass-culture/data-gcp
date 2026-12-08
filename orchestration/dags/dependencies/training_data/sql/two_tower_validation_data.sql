-- Two-tower validation split.
-- params.cutoff_evaluation: clicks from the cutoff T on, of one half of the users
-- (hash); the other half is the test set. Otherwise: the existing split
-- (recommendation_validation_data.sql).
{% if params.cutoff_evaluation %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
    where
        event_date >= (
            select max(cutoff_date)
            from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
        )
        and mod(abs(farm_fingerprint(user_id)), 2) = 0
{% else %}
    {% include "dependencies/training_data/sql/recommendation_validation_data.sql" %}
{% endif %}
