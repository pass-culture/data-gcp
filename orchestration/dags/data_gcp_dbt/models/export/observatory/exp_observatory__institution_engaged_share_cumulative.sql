{% set year = export_scholar_year() %}
{% set start = year.first_month[:4] | int %}
{% set previous_year = (start - 1) ~ "-" ~ start %}

select
    td.territory_code,
    date("{{ export_last_month() }}") as last_month,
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
    (
        a.scholar_year = "{{ year.scholar_year }}"
        and a.partition_month
        between date("{{ year.first_month }}") and date("{{ year.last_month }}")
    )
    or (
        a.scholar_year = "{{ previous_year }}"
        and a.partition_month
        between date("{{ start - 1 }}-09-01") and date("{{ start }}-08-01")
    )
group by td.territory_code, a.scholar_year, a.partition_month
having sum(a.total_institutions) > 0
