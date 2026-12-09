{#
    Block institution_activity: schools credited in the school year shown (see
    portraits_scholar_year), schools that booked, collective bookings and
    amounts of the year, and the share of the credit spent, at the last month
    of that year. Collective data is public (no secret).
#}
{% set year = portraits_scholar_year() %}

with
    activity as (
        select
            td.territory_code,
            sum(a.total_institutions) as total_institutions,
            sum(a.total_engaged_institutions) as total_engaged_institutions,
            sum(a.total_deposit) as total_deposit,
            sum(a.cumulative_amount_spent) as cumulative_amount_spent
        from {{ ref("exp_base__institution_activity") }} as a
        inner join
            {{ ref("exp_institutional__territory_department") }} as td
            on a.department_code = td.department_code
        where
            a.scholar_year = "{{ year.scholar_year }}"
            and a.partition_month = date("{{ year.last_month }}")
        group by td.territory_code
    ),

    bookings as (
        select
            td.territory_code,
            sum(b.total_collective_bookings) as total_collective_bookings,
            sum(b.total_collective_amount_spent) as total_collective_amount_spent
        from {{ ref("exp_base__institution_booking_collective") }} as b
        inner join
            {{ ref("exp_institutional__territory_department") }} as td
            on b.institution_department_code = td.department_code
        where
            b.scholar_year = "{{ year.scholar_year }}"
            and b.partition_month <= date("{{ year.last_month }}")
        group by td.territory_code
    )

select
    t.territory_code,
    date("{{ portraits_last_month() }}") as last_month,
    "{{ year.scholar_year }}" as scholar_year,
    date("{{ year.last_month }}") as scholar_year_last_month,
    coalesce(activity.total_institutions, 0) as total_institutions,
    coalesce(activity.total_engaged_institutions, 0) as total_engaged_institutions,
    cast(
        round(
            100 * safe_divide(
                activity.total_engaged_institutions, activity.total_institutions
            )
        ) as int64
    ) as share_engaged_institutions,
    coalesce(bookings.total_collective_bookings, 0) as total_collective_bookings,
    cast(
        round(coalesce(bookings.total_collective_amount_spent, 0)) as int64
    ) as total_collective_amount_spent,
    cast(
        round(
            100 * safe_divide(activity.cumulative_amount_spent, activity.total_deposit)
        ) as int64
    ) as share_deposit_spent
from {{ ref("exp_institutional__territory") }} as t
left join activity on t.territory_code = activity.territory_code
left join bookings on t.territory_code = bookings.territory_code
