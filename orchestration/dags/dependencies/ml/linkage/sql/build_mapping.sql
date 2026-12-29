-- One row per offer: the link kept is the one with the lowest link_priority.
-- link_method records the heuristic that produced the link; the item_id prefix
-- records the target type (product-*, item_cluster_*, ...).
-- | link_method      | heuristic                                  | priority |
-- | (carried over)   | this run's preserved links                 | 0        |
-- | product_linkage  | ML product workflow (linked_product)       | 1        |
-- | offer_clustering | ML offer workflow (linked_offer)           | 2        |
-- Priority 0 is a safety net: preserved offers were left out of the candidates
-- pool, so in practice they never appear in this run's links.
-- Each branch has one row per offer: product ties are resolved by
-- link_items.py (resolve_product_ties: previous item_id, then the oldest
-- product), and clusters give one cluster per offer. The final order by
-- l.item_id only keeps the query deterministic.
-- linked_at is the date the offer was first linked to its item_id: carried
-- over for preserved links, and for recomputed links that keep the previous
-- item_id; the run date otherwise. The run date is the day the run is for,
-- not the wall clock, so a retry or a cleared task writes the same date: a
-- scheduled run's logical_date is the start of its interval (the previous
-- Wednesday), so it uses data_interval_end; a manual run's interval is the
-- last completed one, so it uses logical_date, its trigger time. max picks the
-- right one in both cases (same pattern as artist_wikidata_dump.py).
-- has_product_tie flags an offer matched to several products with the same
-- score, i.e. a link picked by the tie-break: set by link_items.py, carried
-- over for preserved links, false for clusters. The DAG param
-- recompute_product_ties recomputes only these offers.
-- prev is the previous run's mapping, read for linked_at before this query
-- overwrites it.
-- With one row per offer, dbt int_applicative__offer_item_id reads the link as
-- is (it used to pick arbitrarily between duplicate rows of the same offer).
with
    links as (
        select
            item_id,
            offer_id,
            link_method,
            0 as link_priority,
            linked_at,
            has_product_tie
        from
            `{{ bigquery_tmp_dataset }}.{{ ts_nodash }}_{{ params.preserved_links_table }}`
        union all
        select
            item_id_synchro as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'product_linkage' as link_method,
            1 as link_priority,
            cast(null as date) as linked_at,
            has_product_tie
        from `{{ bigquery_sandbox_dataset }}.linked_product`
        union all
        select
            new_item_id as item_id,
            replace(item_id_candidate, 'offer-', '') as offer_id,
            'offer_clustering' as link_method,
            2 as link_priority,
            cast(null as date) as linked_at,
            false as has_product_tie
        from `{{ bigquery_sandbox_dataset }}.linked_offer`
    ),
    previous_mapping as (
        select offer_id, item_id, linked_at
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
        qualify
            row_number() over (
                partition by offer_id order by linked_at desc, item_id desc
            )
            = 1
    )
select
    l.item_id,
    l.offer_id,
    l.link_method,
    case
        when l.linked_at is not null
        then l.linked_at
        when l.item_id = prev.item_id and prev.linked_at is not null
        then prev.linked_at
        else
            date('{{ ([logical_date, data_interval_end] | max).strftime("%Y-%m-%d") }}')
    end as linked_at,
    l.has_product_tie
from links l
left join previous_mapping prev on prev.offer_id = l.offer_id
qualify
    row_number() over (partition by l.offer_id order by l.link_priority, l.item_id) = 1
