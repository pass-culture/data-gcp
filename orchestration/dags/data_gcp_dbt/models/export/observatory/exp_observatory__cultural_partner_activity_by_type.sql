{% set last_month = observatory_last_month() %}

with
    by_type as (
        select
            td.territory_code,
            a.partner_type as breakdown_code,
            coalesce(
                any_value(l.partner_type_label), a.partner_type
            ) as breakdown_label,
            sum(a.total_active_partners_global) as breakdown_value
        from {{ ref("exp_base__cultural_partner_activity_by_type") }} as a
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on a.partner_department_code = td.department_code
        left join
            {{ ref("exp_base__label_partner_type") }} as l
            on a.partner_type = l.partner_type
        where
            a.partition_month = date("{{ last_month }}")
            and not starts_with(a.partner_type, "tag_")
        group by td.territory_code, a.partner_type
    ),

    breakdown as ({{ observatory_breakdown("by_type", 8, with_other=false) }})

select
    territory_code,
    date("{{ last_month }}") as last_month,
    item_rank,
    item_code,
    item_label,
    item_value
from breakdown
