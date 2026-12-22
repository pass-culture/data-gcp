-- Backend products an offer can be linked to by identifier: one row per product
-- with a valid EAN-13 that the backend accepts (gcuCompatibilityType COMPATIBLE).
with
    product as (
        select
            cast(product.id as string) as product_id,
            product.subcategoryid as product_subcategory_id,
            regexp_replace(product.ean, r'[^0-9]', '') as ean13
        from {{ source("raw", "applicative_database_product") }} as product
        where product.gcucompatibilitytype = 'COMPATIBLE'
    )

select product_id, ean13, product_subcategory_id
from product
where {{ ean13_is_valid("ean13") }} and {{ is_product_ean_prefix("ean13") }}
