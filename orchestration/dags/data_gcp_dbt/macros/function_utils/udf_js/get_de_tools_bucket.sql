{#
    GCS bucket hosting the JS libraries used by the BigQuery JS UDFs
    (e.g. base32-encode/base32.js).
      - new infra (target project pc-data-<env>) : de-tools-eu-<env>
            local_tst -> de-tools-eu-tst | tst -> de-tools-eu-tst
            stg       -> de-tools-eu-stg | prd -> de-tools-eu-prd
      - old infra (passculture-data-*)           : de-tools-<env>
            local -> de-tools-dev | dev / stg / prod -> de-tools-<target>
#}
{% macro get_de_tools_bucket() -%}
    {%- if target.project.startswith("pc-data-") -%}
        {{ return("de-tools-eu-" ~ target.project.replace("pc-data-", "")) }}
    {%- else -%}
        {{ return("de-tools-" ~ {"local": "dev"}.get(target.name, target.name)) }}
    {%- endif -%}
{%- endmacro %}
