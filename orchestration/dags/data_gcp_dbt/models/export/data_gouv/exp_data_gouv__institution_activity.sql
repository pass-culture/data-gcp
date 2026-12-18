-- data.gouv.fr schools of the collective part: credit, engagement and spending since
-- the start of the school year, by department of the school, closed school years
-- only
with
    cells as (
        select
            partition_month,
            scholar_year,
            {{ data_gouv_geo_columns("") }},
            academy_name,
            total_institutions,
            total_engaged_institutions,
            total_ever_credited_institutions,
            total_deposit,
            cumulative_amount_spent,
            cumulative_reimbursed_amount
        from {{ ref("exp_base__institution_activity") }}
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
    sum(total_institutions) as total_institutions,
    sum(total_engaged_institutions) as total_engaged_institutions,
    sum(total_ever_credited_institutions) as total_ever_credited_institutions,
    round(sum(total_deposit), 2) as total_deposit,
    round(sum(cumulative_amount_spent), 2) as cumulative_amount_spent,
    round(sum(cumulative_reimbursed_amount), 2) as cumulative_reimbursed_amount
from cells
group by
    partition_month,
    scholar_year,
    region_code,
    region_name,
    department_code,
    department_name
