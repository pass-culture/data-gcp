select
    partition_month,
    scholar_year,
    region_name,
    academy_name,
    department_code,
    department_name,
    total_institutions,
    total_engaged_institutions,
    total_ever_credited_institutions,
    total_deposit,
    cumulative_deposit,
    cumulative_amount_spent,
    cumulative_reimbursed_amount,
    region_code
from {{ ref("exp_base__institution_activity") }}
