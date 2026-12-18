-- the three channels are exclusive and cover every active partner
select
    territory_code,
    total_active_partners_global,
    total_active_partners_individual_only
    + total_active_partners_dual_part
    + total_active_partners_collective_only as channels_sum
from {{ ref("exp_observatory__cultural_partner_activity") }}
where
    total_active_partners_global
    != total_active_partners_individual_only
    + total_active_partners_dual_part
    + total_active_partners_collective_only
