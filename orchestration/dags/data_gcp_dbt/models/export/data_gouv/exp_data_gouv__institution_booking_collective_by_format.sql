-- data.gouv.fr confirmed collective bookings by offer format and department of the
-- school, closed school years only. A booking counts in each format of its offer:
-- never sum over formats
with
    cells as (
        select
            partition_month,
            scholar_year,
            collective_offer_format,
            {{ data_gouv_geo_columns("institution_") }},
            total_collective_bookings
        from {{ ref("exp_base__institution_booking_collective_by_format") }}
        where {{ data_gouv_school_year_filter("partition_month") }}
    )

select
    partition_month,
    scholar_year,
    collective_offer_format,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_collective_bookings) as total_collective_bookings
from cells
group by
    partition_month,
    scholar_year,
    collective_offer_format,
    region_code,
    region_name,
    department_code,
    department_name
