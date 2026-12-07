-- vidoc export of exp_base__beneficiary_booking: used individual bookings and
-- amounts by cell of residence of the beneficiaries (department, QPV, density)
-- and category, low count rule applied in the base. Regions, France and
-- all categories are sums of these rows.
select
    partition_month,
    region_code,
    region_name,
    department_code,
    department_name,
    territory_group,
    is_in_qpv,
    macro_density_label,
    micro_density_label,
    offer_category_id,
    is_low_count,
    total_used_bookings,
    total_used_amount
from {{ ref("exp_base__beneficiary_booking") }}
