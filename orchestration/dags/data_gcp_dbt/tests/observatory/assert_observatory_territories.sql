with
    pages as (
        select
            countif(territory_code = "FR") = 1
            and countif(territory_code like "R%") = 18
            and countif(territory_code like "D%") = 96
            and countif(territory_code = "COM") = 1 as is_valid
        from
            (
                select distinct territory_code
                from {{ ref("exp_observatory__territory_department") }}
            )
    ),

    pages_by_department as (
        select department_code, countif(territory_code != "FR") as other_pages
        from {{ ref("exp_observatory__territory_department") }}
        group by department_code
    )

select "pages" as failure, cast(null as string) as department_code
from pages
where not is_valid
union all
select "department pages" as failure, department_code
from pages_by_department
where other_pages != if(length(department_code) = 3, 1, 2)
