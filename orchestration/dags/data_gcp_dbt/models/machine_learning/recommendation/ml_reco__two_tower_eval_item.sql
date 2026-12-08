{{ config(materialized="table", cluster_by=["item_id"]) }}

-- Two-tower offline evaluation: the candidate items, i.e. the items with an
-- offer bookable just before the cutoff T, with their features valued at T
-- (data strictly before T), in the same columns as
-- ml_reco__training_data_click_v2. The training job embeds them with the item
-- tower; T = macro two_tower_eval_cutoff_date (run date - 30 days). Items
-- without content features (ml_reco__training_data_item_feature) are left out.
select
    item_at_date.item_id,
    item_at_date.event_date as cutoff_date,
    {{
        two_tower_v2_item_columns(
            "item_at_date",
            "item_content",
            "offer_names_embedding",
            "metadata_embedding",
        )
    }}
from {{ ref("ml_reco__training_data_item_feature_at_date") }} as item_at_date
inner join
    {{ ref("ml_reco__training_data_item_feature") }} as item_content
    on item_at_date.item_id = item_content.item_id
left join
    {{ ref("ml_semantic_embedding__all_items_offer_names_128") }}
    as offer_names_embedding
    on item_at_date.item_id = offer_names_embedding.item_id
left join
    {{ ref("ml_semantic_embedding__all_items_metadata") }} as metadata_embedding
    on item_at_date.item_id = metadata_embedding.item_id
where
    item_at_date.event_date = {{ two_tower_eval_cutoff_date() }}
    and item_at_date.has_bookable_offer
