-- Offers without a backend product that carry a product identifier: one row per
-- offer, with its EAN-13 and where it comes from.
-- 1. field: the offer's EAN, else its ISBN-13, else its ISBN-10 converted to 978...
-- 2. description, only when the field gives nothing and only for physical goods:
-- the description must hold exactly one valid 13-digit product code.
{% set description_subcategories = [
    "LIVRE_PAPIER",
    "LIVRE_AUDIO_PHYSIQUE",
    "SUPPORT_PHYSIQUE_MUSIQUE_CD",
    "SUPPORT_PHYSIQUE_MUSIQUE_VINYLE",
    "PARTITION",
] %}

with
    offer as (
        select
            cast(offer_id as string) as offer_id,
            offer_subcategoryid as offer_subcategory_id,
            offer_description
        from {{ ref("int_applicative__extract_offer") }}
        where offer_product_id is null
    ),

    field_identifier as (
        select
            cast(offer_id as string) as offer_id,
            case
                when {{ ean13_is_valid("ean") }}
                then ean
                when length(isbn) = 13 and {{ ean13_is_valid("isbn") }}
                then isbn
                when length(isbn) = 10
                then {{ isbn10_to_ean13("isbn") }}
            end as ean13
        from {{ ref("int_applicative__offer_ean") }}
    ),

    description_identifier as (
        select
            offer_id,
            array(
                select distinct code
                from
                    unnest(
                        regexp_extract_all(
                            regexp_replace(offer_description, r'[^0-9]', ' '),
                            r'\b[0-9]{13}\b'
                        )
                    ) as code
                where
                    {{ ean13_is_valid("code") }} and {{ is_product_ean_prefix("code") }}
            ) as codes
        from offer
        where
            offer_subcategory_id in ('{{ description_subcategories | join("', '") }}')
            and offer_description is not null
    ),

    identifier as (
        select
            offer.offer_id,
            offer.offer_subcategory_id,
            if(
                {{ is_product_ean_prefix("field_identifier.ean13") }},
                field_identifier.ean13,
                null
            ) as field_ean13,
            if(
                array_length(description_identifier.codes) = 1,
                description_identifier.codes[offset(0)],
                null
            ) as description_ean13
        from offer
        left join field_identifier on offer.offer_id = field_identifier.offer_id
        left join
            description_identifier on offer.offer_id = description_identifier.offer_id
    )

select
    offer_id,
    offer_subcategory_id,
    coalesce(field_ean13, description_ean13) as ean13,
    if(field_ean13 is not null, 'field', 'description') as identifier_source
from identifier
where coalesce(field_ean13, description_ean13) is not null
qualify row_number() over (partition by offer_id order by field_ean13 is null) = 1
