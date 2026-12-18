-- data.gouv.fr credit granted and spent at expiration, summed to the department, as on
-- the observatory pages. Amounts are exact: next to the perturbed counts of the QPV and
-- density cells of exp_data_gouv__diversity they would give the real counts, hence a
-- table of its own without these splits. The base cells under 5 young people have no
-- amount and are left out of the three columns.
-- From May 2023: first expirations of the credits granted since May 2021
with
    cells as (
        select
            deposit_expiration_month,
            {{ data_gouv_geo_columns() }},
            total_expired_deposit_beneficiaries,
            total_deposit_amount_at_expiration,
            total_actual_amount_spent_at_expiration
        from {{ ref("exp_base__diversity") }}
        where
            total_deposit_amount_at_expiration is not null
            and {{ data_gouv_month_filter("deposit_expiration_month", "2023-05-01") }}
    )

select
    deposit_expiration_month,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_expired_deposit_beneficiaries) as total_beneficiaries_with_amount,
    round(
        sum(total_deposit_amount_at_expiration), 2
    ) as total_deposit_amount_at_expiration,
    round(
        sum(total_actual_amount_spent_at_expiration), 2
    ) as total_actual_amount_spent_at_expiration
from cells
group by
    deposit_expiration_month, region_code, region_name, department_code, department_name
