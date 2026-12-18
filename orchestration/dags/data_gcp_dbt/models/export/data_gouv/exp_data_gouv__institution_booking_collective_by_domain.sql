-- data.gouv.fr confirmed collective bookings by educational domain and department of
-- the school, closed school years only. A booking counts in each domain of its offer:
-- never sum over domains
with
    cells as (
        select
            partition_month,
            scholar_year,
            educational_domain_name,
            {{ data_gouv_geo_columns("institution_") }},
            total_collective_bookings
        from {{ ref("exp_base__institution_booking_collective_by_domain") }}
        where {{ data_gouv_school_year_filter("partition_month") }}
    )

select
    partition_month,
    scholar_year,
    educational_domain_name,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_collective_bookings) as total_collective_bookings
from cells
group by
    partition_month,
    scholar_year,
    educational_domain_name,
    region_code,
    region_name,
    department_code,
    department_name
