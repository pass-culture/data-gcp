{#
    Period of the observatory site files.

    observatory_last_month: last month included in the files, as 'YYYY-MM-01'.
    Set it with the dbt var observatory_last_month ('YYYY-MM'); by default it is
    the month before the run date, the last closed month of export_base. The
    semester publication runs in January (2026-12) and July (2027-06).
#}
{% macro observatory_last_month() %}
    {%- set value = var("observatory_last_month", none) -%}
    {%- if value -%} {{ return(value[:7] ~ "-01") }}
    {%- else -%}
        {%- set run_date = modules.datetime.datetime.strptime(ds(), "%Y-%m-%d") -%}
        {%- set first_day = run_date.replace(day=1) -%}
        {%- set previous = first_day - modules.datetime.timedelta(days=1) -%}
        {{ return(previous.strftime("%Y-%m") ~ "-01") }}
    {%- endif -%}
{% endmacro %}

{#
    School year shown in the collective part of the files. A school year runs
    from September to August. From September to January, the current year has
    fewer than 6 months: the files show the previous one, which is closed (the
    January files show 2025-2026). From February to August, they show the
    current year (the July files show 2026-2027, September to June).
    Returns {"scholar_year": "2025-2026", "first_month": "2025-09-01",
    "last_month": "2026-08-01"}, last_month capped at observatory_last_month.
#}
{% macro observatory_scholar_year() %}
    {%- set last = modules.datetime.datetime.strptime(
        observatory_last_month(), "%Y-%m-%d"
    ) -%}
    {%- set start = last.year if last.month >= 9 else last.year - 1 -%}
    {%- set elapsed_months = (last.month - 9) % 12 + 1 -%}
    {%- if elapsed_months < 6 -%} {%- set start = start - 1 -%} {%- endif -%}
    {%- set year_end = (start + 1) ~ "-08-01" -%}
    {%- set capped = [year_end, observatory_last_month()] | min -%}
    {{
        return(
            {
                "scholar_year": start ~ "-" ~ (start + 1),
                "first_month": start ~ "-09-01",
                "last_month": capped,
            }
        )
    }}
{% endmacro %}
