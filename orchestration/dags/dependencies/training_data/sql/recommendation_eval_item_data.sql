-- params.cutoff_evaluation: candidates, the items bookable at the cutoff T with
-- their features at T, embedded by the item tower. Otherwise unused (one
-- placeholder row).
{% if params.cutoff_evaluation %}
    select * from `{{ bigquery_ml_reco_dataset }}`.`two_tower_eval_item`
{% else %} select 1 as unused
{% endif %}
