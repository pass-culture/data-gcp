{#
    Block cultural_partner_activity_by_type: the 8 partner types with the most
    active partners at the last month, without « Autres » (a venue can have
    several types). Label types (tag_*) overlap the main types and are left out.
#}
{% set last_month = observatory_last_month() %}

with
    by_type as (
        select
            td.territory_code,
            a.partner_type as breakdown_code,
            {{ observatory_partner_type_label("a.partner_type") }} as breakdown_label,
            sum(a.total_active_partners_global) as breakdown_value
        from {{ ref("exp_base__cultural_partner_activity_by_type") }} as a
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on a.partner_department_code = td.department_code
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
