-- data.gouv.fr diversity, from the perturbed base: the 3+ categories indicator, its
-- denominator and the amounts granted and spent (empty under 5 young people),
-- closed months only
select
    deposit_expiration_month,
    {{ data_gouv_geo_columns() }},
    is_in_qpv,
    macro_density_label,
    micro_density_label,
    total_expired_deposit_beneficiaries,
    total_3plus_category_booked_beneficiaries,
    round(total_deposit_amount_at_expiration, 2) as total_deposit_amount_at_expiration,
    round(
        total_actual_amount_spent_at_expiration, 2
    ) as total_actual_amount_spent_at_expiration
from {{ ref("exp_base__diversity") }}
-- from May 2023: first expirations of the credits granted since the national
-- opening in May 2021 (24-month credits); earlier ones are pilot cohorts
where {{ data_gouv_month_filter("deposit_expiration_month", "2023-05-01") }}
