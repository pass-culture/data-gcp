-- Links this run keeps instead of recomputing them, written once per run to
-- tmp_<env>.<ts_nodash>_preserved_links.
-- Both linkage_item_candidates_data.sql (offers left out of the pool) and
-- build_mapping.sql (rows carried over) read this table, so they always agree:
-- global_offer can be rebuilt by dbt during the run, and two separate checks
-- could otherwise leave an offer neither a candidate nor carried over.
-- A previous link is preserved when:
-- - its link_method is in params.preserved_link_methods;
-- - its offer is still in global_offer, with no backend product and not in an
-- event series (an offer that got a backend product is set by dbt instead);
-- - its item_id is still a product-* item with a backend product in
-- global_offer. This is deliberately looser than the product workflow's
-- sources, which also need an embedding (linkage_item_sources_data.sql,
-- preprocess.py) and a synchro subcategory (prepare_tables.py): a link must
-- survive a lagging embedding DAG, or the offer, joined to that same missing
-- embedding as a candidate, would lose its link for a run. Neither the
-- offer's nor the product's subcategory is checked either;
-- - it was not a tie between several products, when
-- params.recompute_product_ties is true (to apply a new tie-break rule to the
-- tied offers only, without recomputing every link).
-- Any other previous link is dropped, and its offer is a candidate again.
with
    previous_links as (
        select item_id, offer_id, link_method, linked_at, has_product_tie
        from `{{ params.ml_linkage_dataset }}.item_offer_mapping`
        where
            link_method
            in unnest(array<string> {{ params.preserved_link_methods | tojson }})
            {% if params.recompute_product_ties %}
                and not coalesce(has_product_tie, false)
            {% endif %}
        qualify row_number() over (partition by offer_id order by item_id desc) = 1
    ),
    linkable_offers as (
        select distinct offer_id
        from `{{ bigquery_analytics_dataset }}.global_offer`
        where offer_product_id is null and item_id not like 'event-%'
    ),
    source_items as (
        select distinct item_id
        from `{{ bigquery_analytics_dataset }}.global_offer`
        where offer_product_id is not null
    )
select pl.item_id, pl.offer_id, pl.link_method, pl.linked_at, pl.has_product_tie
from previous_links pl
inner join linkable_offers lo on lo.offer_id = pl.offer_id
inner join source_items si on si.item_id = pl.item_id
