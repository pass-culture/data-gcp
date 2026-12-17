with
    raw_rows as (
        select
            *,
            case
                when metric_id = "02A"
                then "2A"
                when metric_id = "02B"
                then "2B"
                when upper(metric_id) = "TOTAL"
                then "TOTAL"
                when upper(metric_id) like "%97%"
                then right(metric_id, 3)
                else right(metric_id, 2)
            end as department_code,
            date_diff(
                date(execution_date),
                date(
                    extract(year from date_sub(date(execution_date), interval 8 month)),
                    9,
                    1
                ),
                month
            ) as months_into_school_year
        from {{ source("raw_eu9", "adage_involved_student") }}
    ),

    department_pupils as (
        select
            population.department_code,
            round(sum(population.population) * 7 / 3) as total_pupils,
            0.8
            + 0.4
            * mod(abs(farm_fingerprint(population.department_code)), 100)
            / 100 as rate_factor
        from {{ source("raw_eu9", "population_department") }} as population
        where
            population.snapshot_month = (
                select max(latest.snapshot_month) as snapshot_month
                from {{ source("raw_eu9", "population_department") }} as latest
            )
            and population.age between 15 and 17
        group by population.department_code
    ),

    pupils as (
        select department_code, total_pupils, rate_factor
        from department_pupils
        union all
        select
            "TOTAL" as department_code,
            sum(total_pupils) as total_pupils,
            1.0 as rate_factor
        from department_pupils
    )

select
    r.* except (department_code, months_into_school_year) replace (  -- noqa: AM04
        coalesce(
            cast(
                round(
                    p.total_pupils
                    * p.rate_factor
                    * (0.15 + 0.05 * least(10, r.months_into_school_year))
                ) as string
            ),
            r.involved_students
        ) as involved_students,
        coalesce(
            cast(p.total_pupils as string), r.total_involved_students
        ) as total_involved_students
    )
from raw_rows as r
left join pupils as p on r.department_code = p.department_code
where r.metric_name = "departements"
union all
select r.* except (department_code, months_into_school_year)  -- noqa: AM04
from raw_rows as r
where r.metric_name != "departements"
