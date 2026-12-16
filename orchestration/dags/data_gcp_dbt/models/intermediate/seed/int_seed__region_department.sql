select
    num_dep as department_code,
    dep_name as department_name,
    {{ insee_region_code("region_code") }} as region_code,
    region_name,
    {{ territory_group("num_dep") }} as territory_group
from {{ source("seed", "region_department") }}
