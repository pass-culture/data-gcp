-- 116 pages: FR, 13 regions, 5 overseas regions, 96 departments, COM; every
-- department belongs to FR and to exactly one other page
with
    levels as (
        select
            countif(territory_level = "country") = 1
            and countif(territory_level = "region") = 13
            and countif(territory_level = "drom") = 5
            and countif(territory_level = "department") = 96
            and countif(territory_level = "com") = 1 as is_valid
        from {{ ref("exp_institutional__territory") }}
    ),

    pages_by_department as (
        select department_code, countif(territory_code != "FR") as other_pages
        from {{ ref("exp_institutional__territory_department") }}
        group by department_code
    )

select "levels" as failure, cast(null as string) as department_code
from levels
where not is_valid
union all
select "department pages" as failure, department_code
from pages_by_department
-- a metropolitan department is on its page and its region's page
where other_pages != if(length(department_code) = 3, 1, 2)
