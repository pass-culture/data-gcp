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

{# September to January: previous (closed) school year; February to August: current one. #}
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
