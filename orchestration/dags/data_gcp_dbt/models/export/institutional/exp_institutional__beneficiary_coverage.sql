{#
    Block beneficiary_coverage: coverage rate at 18 (milestone_age 19) and 17
    (milestone_age 18) over the 24 months up to the last month. Beneficiaries
    over 12 months (perturbed cells) over the INSEE population over 12 months,
    both summed on the population departments, as external_reporting__coverage.
    Not capped: a department can exceed 100 %. A page without population
    (some overseas collectivities) has no row: not_available.
#}
{% set last_month = portraits_last_month() %}

with
    department_coverage as (
        select
            population.partition_month,
            population.milestone_age,
            population.department_code,
            population.total_population_last_12_months,
            coalesce(
                beneficiary.total_beneficiaries_last_12_months, 0
            ) as total_beneficiaries_last_12_months
        from {{ ref("exp_base__population_coverage") }} as population
        left join
            {{ ref("exp_base__beneficiary_coverage") }} as beneficiary
            on population.partition_month = beneficiary.partition_month
            and population.milestone_age = beneficiary.milestone_age
            and population.department_code = beneficiary.department_code
        where
            population.milestone_age in (18, 19)
            and population.partition_month
            between date_sub(date("{{ last_month }}"), interval 23 month) and date(
                "{{ last_month }}"
            )
    )

select
    td.territory_code,
    date("{{ last_month }}") as last_month,
    cast(c.milestone_age as string) as series_code,
    if(c.milestone_age = 19, "18 ans", "17 ans") as series_label,
    c.partition_month,
    round(
        100 * safe_divide(
            sum(c.total_beneficiaries_last_12_months),
            sum(c.total_population_last_12_months)
        ),
        1
    ) as coverage_rate
from department_coverage as c
inner join
    {{ ref("exp_institutional__territory_department") }} as td
    on c.department_code = td.department_code
group by td.territory_code, c.milestone_age, c.partition_month
having sum(c.total_population_last_12_months) > 0
