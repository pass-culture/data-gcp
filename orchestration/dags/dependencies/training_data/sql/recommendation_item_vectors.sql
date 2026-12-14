-- Item metadata embedding (embedding-gemma) of the two-tower vector_lookup feature,
-- one row per item of the training clicks: exported once per run and looked up by
-- item_id in the item tower, instead of being repeated on every click. Cut to its
-- first 128 dimensions (Matryoshka). Items without an embedding are left out: they
-- get the zero vector of unknown ids.
with
    items as (
        select distinct item_id
        from `{{ bigquery_ml_reco_dataset }}`.`training_data_{{ params.input_type }}`
        where
            event_date
            >= date_sub(date("{{ ds }}"), interval {{ params.event_day_number }} day)
    )

select
    items.item_id,
    array_slice(
        metadata_embedding.all_items_metadata_embedding, 0, 127
    ) as item_metadata_embedding
from items
inner join
    `{{ bigquery_ml_semantic_embedding_dataset }}`.`all_items_metadata`
    as metadata_embedding
    on items.item_id = metadata_embedding.item_id
