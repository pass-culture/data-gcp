select
    partition_month,
    scholar_year,
    {{ insee_region_code("region_code") }} as region_code,
    region_name,
    academy_name,
    department_code,
    department_name,
    cast(total_eligible_students as int64) as total_eligible_students,
    cast(total_engaged_students as int64) as total_engaged_students
from {{ ref("metrics_student__coverage") }}
where partition_month < date_trunc(date('{{ ds() }}'), month)
