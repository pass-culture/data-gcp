-- data.gouv.fr beneficiaries by department: sums of the perturbed cells, closed months
-- only, same indicators as the observatory pages (no age, QPV nor density split). From
-- May 2021: national opening of the individual credit at 18 (pilot before)
with
    cells as (
        select
            partition_month,
            {{ data_gouv_geo_columns() }},
            total_beneficiaries,
            total_actual_beneficiaries
        from {{ ref("exp_base__beneficiary") }}
        where {{ data_gouv_month_filter("partition_month", "2021-05-01") }}
    )

select
    partition_month,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_beneficiaries) as total_beneficiaries,
    sum(total_actual_beneficiaries) as total_actual_beneficiaries
from cells
group by partition_month, region_code, region_name, department_code, department_name
