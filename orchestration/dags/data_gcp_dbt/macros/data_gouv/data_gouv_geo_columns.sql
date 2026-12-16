{% macro data_gouv_geo_columns() %}
    {#
        Geographic columns of the data.gouv.fr exports, formatted as INSEE COG codes
        so that csv-detective recognises them:
            - region_code comes from export_base as a zero-padded string ('01'
              for Guadeloupe), null for non-localised beneficiaries (macro
              insee_region_code); the 'non localisé' label is kept so that
              national totals stay complete.
            - overseas collectivities (975, 977, 978, 986, 987, 988) have no
              region code; their region label 'Collectivités d'outre-mer' and
              the COG department names come from the seed region_department.
    #}
    region_code,
    region_name,
    nullif(department_code, "-1") as department_code,
    department_name
{% endmacro %}

{% macro data_gouv_month_filter(month_column, first_month) %}
    {#-
        Published months: from first_month (start of the national passe Culture,
        see the models) to the last closed month (the current month is still
        being filled)
    -#}
    {{ month_column }} >= date("{{ first_month }}")
    and {{ month_column }} < date_trunc(date("{{ ds() }}"), month)
{% endmacro %}
