{{ config(severity="warn") }}

select distinct "offer_category_id" as code_column, b.offer_category_id as code
from {{ ref("exp_base__beneficiary_booking") }} as b
left join
    {{ ref("exp_base__label_offer_category") }} as l
    on b.offer_category_id = l.offer_category_id
where l.offer_category_id is null
union distinct
select distinct "partner_type" as code_column, b.partner_type as code
from {{ ref("exp_base__cultural_partner_activity_by_type") }} as b
left join
    {{ ref("exp_base__label_partner_type") }} as l on b.partner_type = l.partner_type
where l.partner_type is null and not starts_with(b.partner_type, "tag_")
union distinct
select distinct
    "collective_offer_format" as code_column, b.collective_offer_format as code
from {{ ref("exp_base__institution_booking_collective_by_format") }} as b
left join
    {{ ref("exp_base__label_collective_offer_format") }} as l
    on b.collective_offer_format = l.collective_offer_format
where l.collective_offer_format is null
