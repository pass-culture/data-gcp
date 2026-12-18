select
    partition_month,
    scholar_year,
    institution_region_name,
    institution_region_code,
    institution_department_name,
    institution_department_code,
    institution_academy_name,
    total_collective_bookings,
    total_collective_amount_spent,
    total_actions,
    total_action_amount
from {{ ref("exp_base__institution_booking_collective") }}
