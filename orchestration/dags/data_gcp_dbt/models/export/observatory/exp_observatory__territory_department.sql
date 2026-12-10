select "FR" as territory_code, department_code
from {{ ref("int_seed__region_department") }}
union all
select concat("R", lpad(region_code, 2, "0")) as territory_code, department_code
from {{ ref("int_seed__region_department") }}
where territory_group in ("METRO", "DROM")
union all
select concat("D", department_code) as territory_code, department_code
from {{ ref("int_seed__region_department") }}
where territory_group = "METRO"
union all
select "COM" as territory_code, department_code
from {{ ref("int_seed__region_department") }}
where territory_group = "COM"
