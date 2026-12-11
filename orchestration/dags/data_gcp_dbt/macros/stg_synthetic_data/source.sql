{#
    source() override: on staging, the raw tables of stg_synthetic_sources() are
    read from their int_stg_synthetic__<table> model, a copy where anonymised or
    empty values are replaced by plausible ones. Everywhere else, and in the
    stg_synthetic folder itself (models and tests), it is the dbt source().
#}
{% macro stg_synthetic_sources() %}
    {{ return(["raw.applicative_database_user", "raw.adage_involved_student"]) }}
{% endmacro %}

{% macro source(source_name, table_name) %}
    {%- set synthetic_model = "int_stg_synthetic__" ~ table_name -%}
    {%- if (
        var("ENV_SHORT_NAME") == "stg"
        and source_name ~ "." ~ table_name in stg_synthetic_sources()
        and "stg_synthetic" not in model.original_file_path
    ) -%}
        {{ return(builtins.ref(synthetic_model)) }}
    {%- endif -%}
    {{ return(builtins.source(source_name, table_name)) }}
{% endmacro %}
