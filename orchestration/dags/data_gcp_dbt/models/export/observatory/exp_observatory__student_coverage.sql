{% set year = observatory_scholar_year() %}

with
    -- ADAGE snapshots are not monthly: last month of the year with data
    snapshot as (
        select max(partition_month) as partition_month
        from {{ ref("exp_base__student_coverage") }}
        where
            scholar_year = "{{ year.scholar_year }}"
            and partition_month <= date("{{ year.last_month }}")
            and total_eligible_students > 0
    )

select
    td.territory_code,
    date("{{ observatory_last_month() }}") as last_month,
    s.scholar_year,
    s.partition_month as snapshot_month,
    cast(sum(s.total_engaged_students) as int64) as total_engaged_students,
    cast(
        round(
            100
            * safe_divide(sum(s.total_engaged_students), sum(s.total_eligible_students))
        ) as int64
    ) as share_engaged_students
from {{ ref("exp_base__student_coverage") }} as s
inner join snapshot on s.partition_month = snapshot.partition_month
inner join
    {{ ref("exp_observatory__territory_department") }} as td
    on s.department_code = td.department_code
where s.scholar_year = "{{ year.scholar_year }}"
group by td.territory_code, s.scholar_year, s.partition_month
having sum(s.total_eligible_students) > 0
