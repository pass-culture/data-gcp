select
    num_dep as department_code,
    dep_name as department_name,
    cast(cast(region_code as int64) as string) as region_code,
    region_name,
    {{ territory_group("num_dep") }} as territory_group
from {{ source("seed", "region_department") }}
-- Corsica is 2A and 2B
where num_dep != "20"
