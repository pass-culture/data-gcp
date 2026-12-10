{#
    export_last_month(): last month of an export, 'YYYY-MM-01'.
    The dbt var export_last_month ('YYYY-MM') if set, else the month before the
    run date. Shared by the observatory and data.gouv.fr exports.
#}
{% macro export_last_month() %}
    {%- set run_date = modules.datetime.date.fromisoformat(ds()) -%}
    {%- set previous = run_date.replace(day=1) - modules.datetime.timedelta(days=1) -%}
    {{ return(var("export_last_month", previous.strftime("%Y-%m"))[:7] ~ "-01") }}
{% endmacro %}

{#
    export_scholar_year(): school year shown by an export, as
    {"scholar_year": "2025-2026", "first_month": "2025-09-01", "last_month": ...}.
    The last closed year until January, the current one from February: it starts
    in the year of export_last_month() minus 13 months. last_month is August, or
    export_last_month() while the year is running.
#}
{% macro export_scholar_year() %}
    {%- set last_month = export_last_month() -%}
    {%- set months = last_month[:4] | int * 12 + last_month[5:7] | int - 1 - 13 -%}
    {%- set start = months // 12 -%}
    {{
        return(
            {
                "scholar_year": start ~ "-" ~ (start + 1),
                "first_month": start ~ "-09-01",
                "last_month": [(start + 1) ~ "-08-01", last_month] | min,
            }
        )
    }}
{% endmacro %}
