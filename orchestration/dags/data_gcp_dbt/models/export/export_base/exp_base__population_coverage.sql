-- INSEE population estimation (data-insee-population project): the denominator
-- of the coverage rates. Public estimates, not data about pass Culture users:
-- no perturbation. Not our source: VIDOC gets it, data.gouv.fr publishes only
-- the numerator (exp_base__beneficiary_coverage).
-- Same milestone ages as exp_base__beneficiary_coverage (16 to 19).
select
    partition_month,
    birth_month,
    cast(milestone_age as int64) as milestone_age,
    department_code,
    department_name,
    region_name,
    region_code,
    total_population_last_12_months
from {{ ref("metrics_population__coverage") }}
where milestone_age in ("16", "17", "18", "19")
