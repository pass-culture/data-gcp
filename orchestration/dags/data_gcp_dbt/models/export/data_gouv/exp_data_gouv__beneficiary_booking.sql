-- data.gouv.fr used individual bookings and amounts by territory of residence and
-- category: fine cells of the base, low count rule applied there, closed months
-- only
select
    partition_month,
    {{ data_gouv_geo_columns() }},
    is_in_qpv,
    macro_density_label,
    micro_density_label,
    offer_category_id,
    is_low_count,
    total_used_bookings,
    round(total_used_amount, 2) as total_used_amount
from {{ ref("exp_base__beneficiary_booking") }}
where {{ data_gouv_month_filter("partition_month", "2022-01-01") }}
