-- data.gouv.fr collective bookings and amounts by territory of the venue, one row per
-- published level, statistical secret of businesses applied in the base
select
    partition_month,
    territory_level,
    territory_code,
    territory_name,
    region_code,
    is_statistic_secret,
    total_collective_bookings,
    round(total_collective_amount_spent, 2) as total_collective_amount_spent
from {{ ref("exp_base__cultural_partner_booking_collective") }}
where
    territory_level in ("DEP", "REG", "NAT")
    and {{ data_gouv_month_filter("partition_month", "2022-01-01") }}
