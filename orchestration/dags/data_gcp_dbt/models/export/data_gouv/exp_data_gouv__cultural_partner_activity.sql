-- data.gouv.fr active and activated cultural partners, summed to the department of
-- the venue. From June 2023: first month with a full 365-day window (the history
-- of bookable offers starts on 2022-06-10)
with
    cells as (
        select
            partition_month,

            {{ data_gouv_geo_columns("partner_") }},

            total_active_partners_global,
            total_active_partners_individual,
            total_active_partners_collective,
            total_active_partners_dual_part,
            total_active_partners_individual_only,
            total_active_partners_collective_only,
            total_cumulative_activated_partners_global,
            total_cumulative_activated_partners_individual,
            total_cumulative_activated_partners_collective,
            total_cumulative_activated_partners_dual_part,
            total_cumulative_activated_partners_individual_only,
            total_cumulative_activated_partners_collective_only
        from {{ ref("exp_base__cultural_partner_activity") }}
        where
            total_cumulative_activated_partners_global > 0
            and {{ data_gouv_month_filter("partition_month", "2023-06-01") }}
    )

select
    partition_month,
    region_code,
    region_name,
    department_code,
    department_name,

    sum(total_active_partners_global) as total_active_partners_global,
    sum(total_active_partners_individual) as total_active_partners_individual,
    sum(total_active_partners_collective) as total_active_partners_collective,
    sum(total_active_partners_dual_part) as total_active_partners_dual_part,
    sum(total_active_partners_individual_only) as total_active_partners_individual_only,
    sum(total_active_partners_collective_only) as total_active_partners_collective_only,
    sum(
        total_cumulative_activated_partners_global
    ) as total_cumulative_activated_partners_global,
    sum(
        total_cumulative_activated_partners_individual
    ) as total_cumulative_activated_partners_individual,
    sum(
        total_cumulative_activated_partners_collective
    ) as total_cumulative_activated_partners_collective,
    sum(
        total_cumulative_activated_partners_dual_part
    ) as total_cumulative_activated_partners_dual_part,
    sum(
        total_cumulative_activated_partners_individual_only
    ) as total_cumulative_activated_partners_individual_only,
    sum(
        total_cumulative_activated_partners_collective_only
    ) as total_cumulative_activated_partners_collective_only
from cells
group by partition_month, region_code, region_name, department_code, department_name
