-- data.gouv.fr beneficiary coverage, from the perturbed base (numerator of the
-- coverage rate). The INSEE population denominator is not republished: it is public
-- INSEE data, see the documentation for the computation code
select
    partition_month,
    {{ data_gouv_geo_columns() }},
    milestone_age,
    total_beneficiaries_last_12_months
from {{ ref("exp_base__beneficiary_coverage") }}
-- from May 2021: national opening of the individual credit at 18 (pilot before)
where
    -- the two ages of the observatory pages (coverage at 17 and 18)
    milestone_age in (18, 19)
    and {{ data_gouv_month_filter("partition_month", "2021-05-01") }}
