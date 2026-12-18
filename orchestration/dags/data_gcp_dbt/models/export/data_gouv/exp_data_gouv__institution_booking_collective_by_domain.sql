-- data.gouv.fr confirmed collective bookings by educational domain and department of
-- the school, closed school years only. A booking counts in each domain of its
-- offer: never sum over domains
with
    cells as (
        select
            partition_month,
            scholar_year,
            educational_domain_name,
            {{ data_gouv_geo_columns("institution_") }},
            institution_academy_name as academy_name,
            total_collective_bookings,
            total_collective_booking_amount,
            total_collective_tickets,
            total_labelled_collective_bookings,
            total_collective_institutions,
            cumulative_total_collective_institutions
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
    max(academy_name) as academy_name,
    sum(total_collective_bookings) as total_collective_bookings,
    round(sum(total_collective_booking_amount), 2) as total_collective_booking_amount,
    sum(total_collective_tickets) as total_collective_tickets,
    sum(total_labelled_collective_bookings) as total_labelled_collective_bookings,
    sum(total_collective_institutions) as total_collective_institutions,
    sum(
        cumulative_total_collective_institutions
    ) as cumulative_total_collective_institutions
from cells
group by
    partition_month,
    scholar_year,
    educational_domain_name,
    region_code,
    region_name,
    department_code,
    department_name
