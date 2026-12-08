-- params.cutoff_evaluation: test users with their features at the cutoff T,
-- embedded by the user tower. Otherwise unused (one placeholder row).
{% if params.cutoff_evaluation %}
    select *
    from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_user`
    where mod(abs(farm_fingerprint(user_id)), 2) = 1
{% else %} select 1 as unused
{% endif %}
