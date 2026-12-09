{#
    Block cultural_partner_activity: active partners at the last month (a
    bookable offer in the last 365 days), split by channel (individual only,
    both, collective only), partners that ever had a bookable offer, and the
    share active on the collective channel. Venue counts add up across
    municipalities (a venue has one location).
#}
{% set last_month = portraits_last_month() %}
{% set columns = [
    "total_active_partners_global",
    "total_active_partners_collective",
    "total_active_partners_individual_only",
    "total_active_partners_dual_part",
    "total_active_partners_collective_only",
    "total_cumulative_activated_partners_global",
] %}

with
    totals as (
        select
            td.territory_code,
            {% for column in columns %}
                sum(a.{{ column }}) as {{ column }}{% if not loop.last %},{% endif %}
            {% endfor %}
        from {{ ref("exp_base__cultural_partner_activity") }} as a
        inner join
            {{ ref("exp_institutional__territory_department") }} as td
            on a.partner_department_code = td.department_code
        where a.partition_month = date("{{ last_month }}")
        group by td.territory_code
    )

select
    t.territory_code,
    date("{{ last_month }}") as last_month,
    {% for column in columns %}
        coalesce(totals.{{ column }}, 0) as {{ column }},
    {% endfor %}
    {% for part in ["individual_only", "dual_part", "collective_only"] %}
        cast(
            round(
                100 * safe_divide(
                    totals.total_active_partners_{{ part }},
                    totals.total_active_partners_global
                )
            ) as int64
        ) as share_active_partners_{{ part }},
    {% endfor %}
    cast(
        round(
            100 * safe_divide(
                totals.total_active_partners_collective,
                totals.total_active_partners_global
            )
        ) as int64
    ) as share_active_partners_collective
from {{ ref("exp_institutional__territory") }} as t
left join totals on t.territory_code = totals.territory_code
