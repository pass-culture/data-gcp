{% set last_month = observatory_last_month() %}

with
    pages as (
        select
            territory_code,
            count(*) as total_departments,
            any_value(department_code) as department_code
        from {{ ref("exp_observatory__territory_department") }}
        group by territory_code
    ),

    levels as (
        select
            territory_code,
            case
                when territory_code = "FR"
                then "NAT"
                when territory_code = "COM"
                then "GROUP"
                when territory_code like "R%" and total_departments > 1
                then "REG"
                else "DEP"
            end as venue_level,
            case
                when territory_code = "FR"
                then "NAT"
                when territory_code = "COM"
                then "COM"
                when territory_code like "R%" and total_departments > 1
                then cast(cast(substr(territory_code, 2) as int64) as string)
                when territory_code like "R%"
                then department_code
                else substr(territory_code, 2)
            end as venue_code
        from pages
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
