-- data.gouv.fr confirmed collective bookings by department of the school, closed
-- school years only
with
    cells as (
        select
            partition_month,
            scholar_year,
            {{ data_gouv_geo_columns("institution_") }},
            institution_academy_name as academy_name,
            total_collective_bookings,
            total_collective_amount_spent
        from {{ ref("exp_base__institution_booking_collective") }}
        where {{ data_gouv_school_year_filter("partition_month") }}
    )

select
    partition_month,
    scholar_year,
    region_code,
    region_name,
    department_code,
    department_name,
    max(academy_name) as academy_name,
    sum(total_collective_bookings) as total_collective_bookings,
    round(sum(total_collective_amount_spent), 2) as total_collective_amount_spent
from cells
group by
    partition_month,
    scholar_year,
    region_code,
    region_name,
    department_code,
    department_name
