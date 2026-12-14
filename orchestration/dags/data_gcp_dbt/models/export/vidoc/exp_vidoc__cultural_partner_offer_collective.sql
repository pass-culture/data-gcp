select
    partition_month,
    scholar_year,
    venue_region_name,
    venue_region_code,
    venue_department_name,
    venue_department_code,
    total_created_bookable_collective_offers,
    total_prereserved_bookable_collective_offers,
    new_bookable_offer_partners
from {{ ref("exp_base__cultural_partner_offer_collective") }}
