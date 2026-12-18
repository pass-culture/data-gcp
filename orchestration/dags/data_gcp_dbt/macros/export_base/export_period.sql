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
    {"scholar_year": "2025-2026", "first_month": "2025-09-01", "last_month": "2026-08-01"}.
    The last closed school year at export_last_month(): a school year runs from
    September to August, a running one is never published. Series also show the
    school year before.
#}
{% macro export_scholar_year() %}
    {%- set last_month = export_last_month() -%}
    {%- set year = last_month[:4] | int -%}
    {%- set end = year if last_month[5:7] | int >= 8 else year - 1 -%}
    {{
        return(
            {
                "scholar_year": (end - 1) ~ "-" ~ end,
                "first_month": (end - 1) ~ "-09-01",
                "last_month": end ~ "-08-01",
            }
        )
    }}
{% endmacro %}
