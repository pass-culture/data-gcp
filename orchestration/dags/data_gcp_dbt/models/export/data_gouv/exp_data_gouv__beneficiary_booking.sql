-- data.gouv.fr used individual bookings and amounts by department of residence and
-- category, closed months only. No QPV nor density split, as on the observatory pages.
-- The cells masked by the low count rule of the base are left out of the sums
with
    cells as (
        select
            partition_month,
            {{ data_gouv_geo_columns() }},
            offer_category_id,
            total_used_bookings,
            total_used_amount
        from {{ ref("exp_base__beneficiary_booking") }}
        where
            not is_low_count
            and {{ data_gouv_month_filter("partition_month", "2022-01-01") }}
    )

select
    partition_month,
    region_code,
    region_name,
    department_code,
    department_name,
    offer_category_id,
    sum(total_used_bookings) as total_used_bookings,
    round(sum(total_used_amount), 2) as total_used_amount
from cells
group by
    partition_month,
    region_code,
    region_name,
    department_code,
    department_name,
    offer_category_id
