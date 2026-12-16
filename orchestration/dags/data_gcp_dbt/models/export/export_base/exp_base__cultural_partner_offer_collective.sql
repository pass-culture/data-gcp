select
    partition_month,
    scholar_year,
    venue_region_name,
    {{ insee_region_code("venue_region_code") }} as venue_region_code,
    venue_department_name,
    venue_department_code,
    sum(
        total_created_bookable_collective_offers
    ) as total_created_bookable_collective_offers,
    sum(
        total_prereserved_bookable_collective_offers
    ) as total_prereserved_bookable_collective_offers,
    sum(new_bookable_offer_partners) as new_bookable_offer_partners
from {{ ref("metrics_cultural_partner__offer_collective") }}
where
    partition_month <= date_trunc(date_sub(date('{{ ds() }}'), interval 1 month), month)
    and partition_month >= date('{{ var("EXPORT_START_DATE") }}')
group by
    partition_month,
    scholar_year,
    venue_region_name,
    venue_region_code,
    venue_department_name,
    venue_department_code
