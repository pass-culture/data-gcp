-- data.gouv.fr pupils who took part in a collective project, by department of the
-- school, closed school years only. The eligible pupils (ADAGE) are private and
-- never published
with
    cells as (
        select
            partition_month,
            scholar_year,
            {{ data_gouv_geo_columns("") }},
            academy_name,
            total_engaged_students
        from {{ ref("exp_base__student_coverage") }}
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
    sum(total_engaged_students) as total_engaged_students
from cells
group by
    partition_month,
    scholar_year,
    region_code,
    region_name,
    department_code,
    department_name
