with
    source as (
        select
            partition_month,
            region_name,
            region_code,
            department_name,
            department_code,
            -- impossible ages are merged into the unknown age before perturbation
            {{ plausible_beneficiary_age("age_at_calculation", "partition_month") }}
            as age_at_calculation,
            is_in_qpv,
            macro_density_label,
            micro_density_label,
            -- a credit is usable until the day before the 21st birthday at most: an
            -- actual beneficiary aged 21 or more on the first day of the month is a
            -- data inconsistency (a few dozen), counted as not actual
            sum(
                if(age_at_calculation >= 21, 0, total_actual_beneficiaries)
            ) as total_actual_beneficiaries,
            sum(total_beneficiaries) as total_beneficiaries,
            mod(abs(sum(cell_key_beneficiaries)), 256) as cell_key_beneficiaries,
            mod(
                abs(sum(cell_key_actual_beneficiaries)), 256
            ) as cell_key_actual_beneficiaries
        from {{ ref("metrics_beneficiary") }}
        group by
            partition_month,
            region_name,
            region_code,
            department_name,
            department_code,
            {{ plausible_beneficiary_age("age_at_calculation", "partition_month") }},
            is_in_qpv,
            macro_density_label,
            micro_density_label
    ),

    perturbed as (
        select
            s.partition_month,
            s.region_name,
            s.region_code,
            s.department_name,
            s.department_code,
            s.age_at_calculation,
            s.is_in_qpv,
            s.macro_density_label,
            s.micro_density_label,
            {{
                apply_perturbation(
                    "s.total_actual_beneficiaries",
                    "total_actual_beneficiaries",
                    "pt_actual",
                )
            }},
            {{
                apply_perturbation(
                    "s.total_beneficiaries", "total_beneficiaries", "pt_benef"
                )
            }}
        from
            source as s
            {{
                perturbation_join(
                    "pt_benef", "s.total_beneficiaries", "s.cell_key_beneficiaries"
                )
            }}
            {{
                perturbation_join(
                    "pt_actual",
                    "s.total_actual_beneficiaries",
                    "s.cell_key_actual_beneficiaries",
                )
            }}
    )

-- Nested cohort (active ⊂ ever credited): perturbations are independent, so cap the
-- perturbed numerator at the perturbed denominator to keep shares <= 100%
select
    partition_month,
    region_name,
    {{ insee_region_code("region_code") }} as region_code,
    department_name,
    department_code,
    age_at_calculation,
    is_in_qpv,
    macro_density_label,
    micro_density_label,
    total_beneficiaries,
    least(total_actual_beneficiaries, total_beneficiaries) as total_actual_beneficiaries
from perturbed
-- a cell whose counts are all 0 had 1 to 5 young people (rows only exist for
-- cells with at least one): left out, so that a missing combination reads as 0
-- or a very small count. Sums are unchanged
where total_beneficiaries > 0
