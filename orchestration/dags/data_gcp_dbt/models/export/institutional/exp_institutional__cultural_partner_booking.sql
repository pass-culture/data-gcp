{#
    Block cultural_partner_booking: bookings received by the venues of the
    page since January 2022 (individual: used bookings and revenue; collective:
    confirmed bookings and amounts). The base publishes one row per level
    (DEP, REG, GROUP, NAT) under the statistical secret of businesses: the page
    reads the row of its own level, never a sum of departments. A total is
    null when one of its months is secret.
        FR: NAT; region: REG; overseas region: its department; department: DEP;
        COM: the territory group COM.
#}
{% set last_month = portraits_last_month() %}

with
    levels as (
        select
            t.territory_code,
            case
                t.territory_level
                when "country"
                then "NAT"
                when "region"
                then "REG"
                when "com"
                then "GROUP"
                else "DEP"
            end as venue_level,
            case
                t.territory_level
                when "country"
                then "NAT"
                when "region"
                then cast(cast(t.insee_code as int64) as string)
                when "com"
                then "COM"
                when "drom"
                then any_value(td.department_code)
                else t.insee_code
            end as venue_code
        from {{ ref("exp_institutional__territory") }} as t
        left join
            {{ ref("exp_institutional__territory_department") }} as td
            on t.territory_code = td.territory_code
        group by t.territory_code, t.territory_level, t.insee_code
    ),

    individual as (
        select
            territory_level,
            territory_code,
            logical_or(is_statistic_secret) as is_secret,
            sum(total_bookings) as total_bookings,
            sum(total_revenue_amount) as total_revenue_amount
        from {{ ref("exp_base__cultural_partner_booking_individual") }}
        where partition_month between "2022-01-01" and date("{{ last_month }}")
        group by territory_level, territory_code
    ),

    collective as (
        select
            territory_level,
            territory_code,
            logical_or(is_statistic_secret) as is_secret,
            sum(total_collective_bookings) as total_collective_bookings,
            sum(total_collective_amount_spent) as total_collective_amount_spent
        from {{ ref("exp_base__cultural_partner_booking_collective") }}
        where partition_month between "2022-01-01" and date("{{ last_month }}")
        group by territory_level, territory_code
    )

select
    levels.territory_code,
    date("{{ last_month }}") as last_month,
    coalesce(individual.is_secret, false) as is_individual_secret,
    if(individual.is_secret, null, individual.total_bookings) as total_bookings,
    if(
        individual.is_secret,
        null,
        cast(round(individual.total_revenue_amount) as int64)
    ) as total_revenue_amount,
    coalesce(collective.is_secret, false) as is_collective_secret,
    if(
        collective.is_secret, null, collective.total_collective_bookings
    ) as total_collective_bookings,
    if(
        collective.is_secret,
        null,
        cast(round(collective.total_collective_amount_spent) as int64)
    ) as total_collective_amount_spent
from levels
left join
    individual
    on levels.venue_level = individual.territory_level
    and levels.venue_code = individual.territory_code
left join
    collective
    on levels.venue_level = collective.territory_level
    and levels.venue_code = collective.territory_code
