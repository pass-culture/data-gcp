select
    partition_month,
    scholar_year,
    institution_region_name,
    institution_region_code,
    institution_department_name,
    institution_department_code,
    institution_academy_name,
    total_collective_bookings,
    total_collective_amount_spent
from {{ ref("exp_base__institution_booking_collective") }}
