{#
    Departments summed into each Portraits de territoire page (fiche): every
    page total is a sum of department cells of export_base, so that the
    department, region and France figures add up.
        - FR: every department, overseas included;
        - R<region>: the departments of a metropolitan region;
        - R<region> (level drom): the department of an overseas region;
        - D<department>: the department, metropolitan only;
        - COM: the 6 overseas collectivities, on one page.
    Corsica is 2A and 2B: the legacy code 20 of the seed is left out.
#}
with
    departments as (
        select
            num_dep as department_code,
            cast(cast(region_code as int64) as string) as region_code,
            {{ territory_group("num_dep") }} as territory_group
        from {{ source("seed", "region_department") }}
        where num_dep != "20"
    )

select "FR" as territory_code, department_code
from departments
union all
select concat("R", lpad(region_code, 2, "0")) as territory_code, department_code
from departments
where territory_group in ("METRO", "DROM")
union all
select concat("D", department_code) as territory_code, department_code
from departments
where territory_group = "METRO"
union all
select "COM" as territory_code, department_code
from departments
where territory_group = "COM"
