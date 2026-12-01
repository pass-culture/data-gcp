select
    partition_month,
    scholar_year,
    region_code,
    region_name,
    academy_name,
    department_code,
    department_name,
    total_eligible_students,
    total_engaged_students
from {{ ref("metrics_student__coverage") }}
where partition_month < date_trunc(current_date(), month)
