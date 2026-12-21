-- One row per offer: the link kept is the one with the lowest link_priority.
-- link_method records the heuristic that produced the link; the item_id prefix
-- records the target type (product-*, item_cluster_*, ...).
-- | link_method            | heuristic                                | priority |
-- | identifier_field       | EAN/ISBN field = product EAN (live only) | 1        |
-- | identifier_description | description code = product EAN (live)    | 2        |
-- | ean_group              | identifier, no product: ean-<ean13>      | 3        |
-- | (carried over)         | previous link, in preserved_link_methods | 4        |
-- | product_linkage        | ML product workflow (linked_product)     | 5        |
-- | offer_clustering       | ML offer workflow (linked_offer)         | 6        |
-- Identifier links (sandbox.linked_identifier) are used only when
-- params.identifier_linkage is 'live', and win over every other link.
-- Carried-over and identifier-linked offers were left out of the candidates
-- pool, so they do not compete with this run's ML links in practice.
-- Ties are broken on item_id desc, i.e. the same pick as max(item_id) in dbt
-- int_applicative__offer_item_id.
with
    links as (
        {% if params.identifier_linkage == "live" %}
            select
                item_id,
                offer_id,
                link_method,
                case
                    link_method
                    when 'identifier_field'
                    then 1
                    when 'identifier_description'
                    then 2
                    else 3
                end as link_priority,
                current_date() as linked_at
            from `{{ bigquery_sandbox_dataset }}.linked_identifier`
            union all
        {% endif %}
        select item_id, offer_id, link_method, 4 as link_priority, linked_at
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
        where
            link_method is not null
            and link_method
            in unnest(array<string> {{ params.preserved_link_methods | tojson }})
        union all
        select
            item_id_synchro as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'product_linkage' as link_method,
            5 as link_priority,
            current_date() as linked_at
        from `{{ bigquery_sandbox_dataset }}.linked_product`
        union all
        select
            new_item_id as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'offer_clustering' as link_method,
            6 as link_priority,
            current_date() as linked_at
        from `{{ bigquery_sandbox_dataset }}.linked_offer`
    )
select item_id, offer_id, link_method, linked_at
from links
qualify
    row_number() over (partition by offer_id order by link_priority, item_id desc) = 1
