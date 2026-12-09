{#
    Block diversity: young people whose credit expired in the 12 months up to
    the last month, and the share of them who booked in 3 categories or more.
    Sums of the perturbed cells of export_base, then share.
#}
{% set last_month = portraits_last_month() %}

with
    totals as (
        select
            td.territory_code,
            sum(
                d.total_expired_deposit_beneficiaries
            ) as total_expired_deposit_beneficiaries,
            sum(
                d.total_3plus_category_booked_beneficiaries
            ) as total_3plus_category_booked_beneficiaries
        from {{ ref("exp_base__diversity") }} as d
        inner join
            {{ ref("exp_institutional__territory_department") }} as td
            on d.department_code = td.department_code
        where
            d.deposit_expiration_month
            between date_sub(date("{{ last_month }}"), interval 11 month) and date(
                "{{ last_month }}"
            )
        group by td.territory_code
    )

select
    t.territory_code,
    date("{{ last_month }}") as last_month,
    coalesce(
        totals.total_expired_deposit_beneficiaries, 0
    ) as total_expired_deposit_beneficiaries,
    cast(
        round(
            100 * safe_divide(
                totals.total_3plus_category_booked_beneficiaries,
                totals.total_expired_deposit_beneficiaries
            )
        ) as int64
    ) as share_3plus_category_booked_beneficiaries
from {{ ref("exp_institutional__territory") }} as t
left join totals on t.territory_code = totals.territory_code
