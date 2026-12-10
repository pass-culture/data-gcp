{% set last_month = export_last_month() %}

with
    by_category as (
        select
            td.territory_code,
            b.offer_category_id as breakdown_code,
            coalesce(
                any_value(l.offer_category_label), b.offer_category_id
            ) as breakdown_label,
            sum(b.total_used_bookings) as breakdown_value
        from {{ ref("exp_base__beneficiary_booking") }} as b
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on b.department_code = td.department_code
        left join
            {{ ref("exp_base__label_offer_category") }} as l
            on b.offer_category_id = l.offer_category_id
        where
            b.partition_month
            between date("{{ var('EXPORT_START_DATE') }}") and date("{{ last_month }}")
            and b.total_used_bookings is not null
        group by td.territory_code, b.offer_category_id
    ),

    breakdown as ({{ observatory_breakdown("by_category", 5) }})

select
    breakdown.territory_code,
    date("{{ last_month }}") as last_month,
    sum(breakdown.item_value) over (
        partition by breakdown.territory_code
    ) as total_used_bookings,
    breakdown.item_rank,
    breakdown.item_code,
    breakdown.item_label,
    breakdown.item_value,
    cast(breakdown.item_share as int64) as item_share
from breakdown
