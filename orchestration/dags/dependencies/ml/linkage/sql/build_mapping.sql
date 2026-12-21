-- One row per offer: the link kept is the one with the lowest link_priority.
-- link_method records the heuristic that produced the link; the item_id prefix
-- records the target type (product-*, item_cluster_*, ...).
-- | link_method      | heuristic                                   | link_priority |
-- | (carried over)   | previous link, method not in relink_methods | 0             |
-- | product_linkage  | ML product workflow (linked_product)        | 1             |
-- | offer_clustering | ML offer workflow (linked_offer)            | 2             |
-- Carried-over offers were left out of the candidates pool, so they do not
-- compete with this run's links in practice.
-- Ties are broken on item_id desc, i.e. the same pick as max(item_id) in dbt
-- int_applicative__offer_item_id.
with
    links as (
        select item_id, offer_id, link_method, 0 as link_priority, linked_at
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
        where
            link_method is not null
            and link_method
            not in unnest(array<string> {{ params.relink_methods | tojson }})
        union all
        select
            item_id_synchro as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'product_linkage' as link_method,
            1 as link_priority,
            current_date() as linked_at
        from `{{ bigquery_sandbox_dataset }}.linked_product`
        union all
        select
            new_item_id as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'offer_clustering' as link_method,
            2 as link_priority,
            current_date() as linked_at
        from `{{ bigquery_sandbox_dataset }}.linked_offer`
    )
select item_id, offer_id, link_method, linked_at
from links
qualify
    row_number() over (partition by offer_id order by link_priority, item_id desc) = 1
