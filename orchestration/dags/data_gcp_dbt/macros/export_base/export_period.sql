{#
    export_last_month(): last month of an export, 'YYYY-MM-01'.
    The dbt var export_last_month ('YYYY-MM') if set, else the month before the
    run date. Used by the observatory export; data.gouv.fr cuts its months with
    data_gouv_month_filter.
#}
{% macro export_last_month() %}
    {%- set run_date = modules.datetime.date.fromisoformat(ds()) -%}
    {%- set previous = run_date.replace(day=1) - modules.datetime.timedelta(days=1) -%}
    {{ return(var("export_last_month", previous.strftime("%Y-%m"))[:7] ~ "-01") }}
{% endmacro %}

{#
    export_scholar_year(): school year shown by an export, as
    {"scholar_year": "2026-2027", "first_month": "2026-09-01", "last_month": ...}.
    The school year of export_last_month(), running or not: September to
    August. last_month is export_last_month(). Series also show the previous
    school year.
#}
{% macro export_scholar_year() %}
    {%- set last_month = export_last_month() -%}
    {%- set year = last_month[:4] | int -%}
    {%- set start = year if last_month[5:7] | int >= 9 else year - 1 -%}
    {{
        return(
            {
                "scholar_year": start ~ "-" ~ (start + 1),
                "first_month": start ~ "-09-01",
                "last_month": last_month,
            }
        )
    }}
{% endmacro %}
