select
    partition_month,
    scholar_year,
    educational_domain_name,
    institution_region_name,
    institution_region_code,
    institution_department_name,
    institution_department_code,
    institution_academy_name,
    total_collective_bookings,
    total_collective_booking_amount,
    total_collective_tickets,
    total_labelled_collective_bookings,
    total_collective_institutions,
    cumulative_total_collective_institutions
from {{ ref("exp_base__institution_booking_collective_by_domain") }}
