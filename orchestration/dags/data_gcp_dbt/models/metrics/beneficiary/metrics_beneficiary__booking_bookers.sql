select
    partition_month,
    region_name,
    department_name,
    epci_code,
    municipality_code,
    is_in_qpv,
    macro_density_label,
    micro_density_label,
    offer_category_id,
    total_new_bookers,
    total_new_category_bookers
from {{ ref("int_kpi__beneficiary_booking_bookers") }}
