-- Item vectors of the two-tower vector_lookup features (one row per item: item_id,
-- item_metadata_embedding), exported once per run instead of on every click.
-- params.item_vectors off: unused (one placeholder row).
{% if params.item_vectors %}
    select * from `{{ bigquery_ml_reco_dataset }}`.`two_tower_item_vector`
{% else %} select 1 as unused
{% endif %}
