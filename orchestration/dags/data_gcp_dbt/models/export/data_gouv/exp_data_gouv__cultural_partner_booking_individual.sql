-- data.gouv.fr individual bookings and revenue by territory of the venue, one row per
-- published level, statistical secret of businesses applied in the base. The
-- reimbursed and contributed amounts are not published
select
    partition_month,
    territory_level,
    territory_code,
    territory_name,
    region_code,
    is_statistic_secret,
    total_bookings,
    round(total_revenue_amount, 2) as total_revenue_amount
from {{ ref("exp_base__cultural_partner_booking_individual") }}
where
    territory_level in ("DEP", "REG", "NAT")
    and {{ data_gouv_month_filter("partition_month", "2022-01-01") }}
