-- vidoc export of exp_base__population_coverage: INSEE population estimation,
-- denominator of the coverage rates
select
    partition_month,
    birth_month,
    milestone_age,
    department_code,
    department_name,
    region_name,
    region_code,
    total_population_last_12_months
from {{ ref("exp_base__population_coverage") }}
