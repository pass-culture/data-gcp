-- data.gouv.fr diversity by category and department: sums of the perturbed cells,
-- closed
-- months only, no QPV nor density split. The denominator is
-- total_expired_deposit_beneficiaries of exp_data_gouv__diversity (same month and
-- department).
-- From May 2023: first expirations of the credits granted since the national opening in
-- May 2021 (24-month credits); earlier ones are pilot cohorts
with
    cells as (
        select
            deposit_expiration_month,
            {{ data_gouv_geo_columns() }},
            offer_category_id,
            total_category_booked_beneficiaries
        from {{ ref("exp_base__diversity_by_category") }}
        where {{ data_gouv_month_filter("deposit_expiration_month", "2023-05-01") }}
    )

select
    deposit_expiration_month,
    region_code,
    region_name,
    department_code,
    department_name,
    offer_category_id,
    sum(total_category_booked_beneficiaries) as total_category_booked_beneficiaries
from cells
group by
    deposit_expiration_month,
    region_code,
    region_name,
    department_code,
    department_name,
    offer_category_id
