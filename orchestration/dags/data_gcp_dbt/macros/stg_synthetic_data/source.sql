{#
    source() override: on staging, the raw tables of stg_synthetic_sources() are
    read from their int_stg_synthetic__<table> model, a copy where anonymised or
    empty values are replaced by plausible ones. Everywhere else, and in the
    stg_synthetic folder itself (models and tests), it is the dbt source().
#}
{% macro stg_synthetic_sources() %}
    {{
        return(
            ["raw_eu9.applicative_database_user", "raw_eu9.adage_involved_student"]
        )
    }}
{% endmacro %}

{% macro source(source_name, table_name) %}
    {%- set synthetic_model = "int_stg_synthetic__" ~ table_name -%}
    {%- set full_source_name = source_name ~ "." ~ table_name -%}
    {%- set invoking_node_path = (
        model.original_file_path
        if (model is defined and model is not none)
        else ""
    ) -%}
    {%- set is_inside_synthetic_folder = "stg_synthetic" in invoking_node_path -%}

    {%- if (
        var("ENV_SHORT_NAME") == "stg"
        and full_source_name in stg_synthetic_sources()
        and not is_inside_synthetic_folder
    ) -%}
        {{ return(builtins.ref(synthetic_model)) }}
    {%- endif -%}
    {{ return(builtins.source(source_name, table_name)) }}
{% endmacro %}
