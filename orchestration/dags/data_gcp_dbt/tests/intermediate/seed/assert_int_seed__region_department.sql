select
    territory_group,
    count(*) as total_departments,
    count(distinct region_code) as total_regions
from {{ ref("int_seed__region_department") }}
group by territory_group
having
    (
        territory_group = "METRO"
        and (count(*) != 96 or count(distinct region_code) != 13)
    )
    or (territory_group = "DROM" and count(*) != 5)
