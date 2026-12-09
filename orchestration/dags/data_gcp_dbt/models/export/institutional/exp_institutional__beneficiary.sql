{#
    Block beneficiary of the Portraits de territoire: young people credited
    since 2021 and current beneficiaries at the last month, and the shares of
    current beneficiaries living in a QPV or a rural municipality. Sums of the
    perturbed department cells of export_base, then shares.
#}
{% set last_month = portraits_last_month() %}

with
    totals as (
        select
            td.territory_code,
            sum(b.total_beneficiaries) as total_beneficiaries,
            sum(b.total_actual_beneficiaries) as total_actual_beneficiaries,
            sum(
                if(b.is_in_qpv, b.total_actual_beneficiaries, 0)
            ) as total_actual_beneficiaries_in_qpv,
            sum(
                if(b.macro_density_label = "rural", b.total_actual_beneficiaries, 0)
            ) as total_actual_beneficiaries_rural
        from {{ ref("exp_base__beneficiary") }} as b
        inner join
            {{ ref("exp_institutional__territory_department") }} as td
            on b.department_code = td.department_code
        where b.partition_month = date("{{ last_month }}")
        group by td.territory_code
    )

select
    t.territory_code,
    date("{{ last_month }}") as last_month,
    coalesce(totals.total_beneficiaries, 0) as total_beneficiaries,
    coalesce(totals.total_actual_beneficiaries, 0) as total_actual_beneficiaries,
    cast(
        round(
            100 * safe_divide(
                totals.total_actual_beneficiaries_in_qpv,
                totals.total_actual_beneficiaries
            )
        ) as int64
    ) as share_in_qpv,
    cast(
        round(
            100 * safe_divide(
                totals.total_actual_beneficiaries_rural,
                totals.total_actual_beneficiaries
            )
        ) as int64
    ) as share_rural
from {{ ref("exp_institutional__territory") }} as t
left join totals on t.territory_code = totals.territory_code
