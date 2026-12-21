-- data.gouv.fr diversity and spending at credit expiration, by department: sums of the
-- perturbed cells, closed months only. No QPV nor density split: the amounts are exact
-- and, next to the perturbed counts of such small cells, they would give the real
-- counts. The base cells under 5 young people have no amount: they are left out of the
-- amounts and of total_beneficiaries_with_amount, the denominator of the averages.
-- From May 2023: first expirations of the credits granted since the national opening in
-- May 2021 (24-month credits); earlier ones are pilot cohorts
with
    cells as (
        select
            deposit_expiration_month,
            {{ data_gouv_geo_columns() }},
            total_expired_deposit_beneficiaries,
            total_3plus_category_booked_beneficiaries,
            total_deposit_amount_at_expiration,
            total_actual_amount_spent_at_expiration
        from {{ ref("exp_base__diversity") }}
        where {{ data_gouv_month_filter("deposit_expiration_month", "2023-05-01") }}
    )

select
    deposit_expiration_month,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_expired_deposit_beneficiaries) as total_expired_deposit_beneficiaries,
    sum(
        total_3plus_category_booked_beneficiaries
    ) as total_3plus_category_booked_beneficiaries,
    sum(
        if(
            total_deposit_amount_at_expiration is null,
            0,
            total_expired_deposit_beneficiaries
        )
    ) as total_beneficiaries_with_amount,
    round(
        sum(total_deposit_amount_at_expiration), 2
    ) as total_deposit_amount_at_expiration,
    round(
        sum(total_actual_amount_spent_at_expiration), 2
    ) as total_actual_amount_spent_at_expiration
from cells
group by
    deposit_expiration_month, region_code, region_name, department_code, department_name
