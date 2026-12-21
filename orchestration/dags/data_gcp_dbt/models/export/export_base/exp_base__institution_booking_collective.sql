select
    partition_month,
    scholar_year,
    institution_region_name,
    {{ insee_region_code("institution_region_code") }} as institution_region_code,
    institution_department_name,
    institution_department_code,
    max(institution_academy_name) as institution_academy_name,
    sum(total_collective_bookings) as total_collective_bookings,
    sum(total_collective_amount_spent) as total_collective_amount_spent,
    sum(total_actions) as total_actions,
    sum(total_action_amount) as total_action_amount
from {{ ref("metrics_institution__booking_collective") }}
where
    partition_month <= date_trunc(date_sub(date('{{ ds() }}'), interval 1 month), month)
    and partition_month >= date('{{ var("EXPORT_START_DATE") }}')
group by
    partition_month,
    scholar_year,
    institution_region_name,
    institution_region_code,
    institution_department_name,
    institution_department_code
