-- Identifier links: one row per offer without a backend product, outside event
-- series, that carries an identifier (dbt ml_linkage__offer_identifier).
-- - The identifier is the EAN-13 of exactly one COMPATIBLE backend product of the
-- same subcategory (dbt ml_linkage__product_identifier): the offer joins that
-- product's item, link_method identifier_field / identifier_description.
-- - Otherwise the offer gets the EAN item ean-<ean13>, shared by every offer
-- carrying the same identifier, link_method ean_group.
-- params.identifier_linkage = 'off' writes the table empty, without reading the
-- dbt tables, so the DAG also runs where they do not exist yet.
{% if params.identifier_linkage == "off" %}
    select
        cast(null as string) as offer_id,
        cast(null as string) as item_id,
        cast(null as string) as identifier,
        cast(null as string) as link_method
    limit 0
{% else %}
    with
        scope as (
            select cast(go.offer_id as string) as offer_id
            from `{{ bigquery_analytics_dataset }}.global_offer` go
            where go.offer_product_id is null and go.item_id not like 'event-%'
        ),

        offer_identifier as (
            select oi.offer_id, oi.offer_subcategory_id, oi.ean13, oi.identifier_source
            from `{{ params.ml_linkage_dataset }}.offer_identifier` oi
            inner join scope on scope.offer_id = oi.offer_id
        ),

        product_identifier as (
            select
                ean13,
                product_subcategory_id,
                any_value(product_id) as product_id,
                count(*) as product_count
            from `{{ params.ml_linkage_dataset }}.product_identifier`
            group by ean13, product_subcategory_id
        )

    select
        oi.offer_id,
        if(
            pi.product_count = 1,
            concat('product-', pi.product_id),
            concat('ean-', oi.ean13)
        ) as item_id,
        oi.ean13 as identifier,
        if(
            pi.product_count = 1,
            concat('identifier_', oi.identifier_source),
            'ean_group'
        ) as link_method
    from offer_identifier oi
    left join
        product_identifier pi
        on pi.ean13 = oi.ean13
        and pi.product_subcategory_id = oi.offer_subcategory_id
{% endif %}
