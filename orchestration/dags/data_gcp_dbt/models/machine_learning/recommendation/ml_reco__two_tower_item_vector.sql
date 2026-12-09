{{ config(materialized="table", cluster_by=["item_id"]) }}

-- Item metadata embedding (embedding-gemma-300m) of the two-tower v2 pipeline, one
-- row per item: the items of the v2 clicks and the candidates at the evaluation
-- cutoff (ml_reco__training_data_item_feature_at_date). Cut to its first 128
-- dimensions (Matryoshka). Exported once per training run and looked up by item_id
-- in the item tower (frozen table), instead of being repeated on every click.
-- Empty when the item has no embedding.
with
    items as (
        select distinct item_id
        from {{ ref("ml_reco__training_data_item_feature_at_date") }}
    )

select
    items.item_id,
    array_slice(
        metadata_embedding.all_items_metadata_embedding, 0, 127
    ) as item_metadata_embedding
from items
left join
    {{ ref("ml_semantic_embedding__all_items_metadata") }} as metadata_embedding
    on items.item_id = metadata_embedding.item_id
