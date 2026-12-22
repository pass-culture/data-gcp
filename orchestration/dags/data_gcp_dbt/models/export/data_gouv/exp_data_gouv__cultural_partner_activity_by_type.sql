-- data.gouv.fr active cultural partners by type, summed to the department of the
-- venue, same months as exp_data_gouv__cultural_partner_activity. As on the
-- observatory pages, the label rows (tag_*) are left out, and so are the types without
-- any active partner
with
    cells as (
        select
            partition_month,
            partner_type,
            {{ data_gouv_geo_columns("partner_") }},
            total_active_partners_global
        from {{ ref("exp_base__cultural_partner_activity_by_type") }}
        where
            total_active_partners_global > 0
            and not starts_with(partner_type, "tag_")
            and {{ data_gouv_month_filter("partition_month", "2023-06-01") }}
    )

select
    partition_month,
    partner_type,
    region_code,
    region_name,
    department_code,
    department_name,
    sum(total_active_partners_global) as total_active_partners_global
from cells
group by
    partition_month,
    partner_type,
    region_code,
    region_name,
    department_code,
    department_name
