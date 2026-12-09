{#
    Series of the block institution_activity: share of the credited schools
    that booked, by month, from September to the last month of the school year
    shown. One series per page, its code is the school year.
#}
{% set year = observatory_scholar_year() %}

select
    td.territory_code,
    date("{{ observatory_last_month() }}") as last_month,
    a.scholar_year as series_code,
    a.partition_month,
    round(
        100 * safe_divide(sum(a.total_engaged_institutions), sum(a.total_institutions)),
        1
    ) as share_engaged_institutions
from {{ ref("exp_base__institution_activity") }} as a
inner join
    {{ ref("exp_observatory__territory_department") }} as td
    on a.department_code = td.department_code
where
    a.scholar_year = "{{ year.scholar_year }}"
    and a.partition_month
    between date("{{ year.first_month }}") and date("{{ year.last_month }}")
group by td.territory_code, a.scholar_year, a.partition_month
having sum(a.total_institutions) > 0
