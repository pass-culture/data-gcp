{% macro data_gouv_geo_columns(prefix="") %}
    {#
        Geographic columns of the data.gouv.fr exports, formatted as INSEE COG codes
        so that csv-detective recognises them:
            - region_code comes from export_base as a zero-padded string ('01'
              for Guadeloupe), null for non-localised rows (macro
              insee_region_code); the 'non localisé' label is kept so that
              national totals stay complete.
            - overseas collectivities (975, 977, 978, 986, 987, 988) have no
              region code; their region label 'Collectivités d'outre-mer' and
              the COG department names come from the seed region_department.
            - a department without a name (missing, or a code that is not in
              the referential, e.g. '20' for some schools) is 'non localisé',
              without a code.

        prefix: prefix of the columns in the base ('partner_' for the venue,
        'institution_' for the school), dropped in the export.
    #}
    {% set name = "coalesce(" ~ prefix ~ "department_name, 'non localisé')" %}
    {{ prefix }}region_code as region_code,
    coalesce({{ prefix }}region_name, 'non localisé') as region_name,
    if(
        {{ name }} = 'non localisé', null, nullif({{ prefix }}department_code, "-1")
    ) as department_code,
    {{ name }} as department_name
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

{% macro data_gouv_school_year_filter(month_column) %}
    {#-
        Published months of the collective part (schools): closed school years
        only (September to August), from September 2022 (first full year, the
        collective part opened in January 2022) to the last August reached at
        export_last_month(). The observatory pages show the running school year
        instead (export_scholar_year)
    -#}
    {%- set last_month = export_last_month() -%}
    {%- set year = last_month[:4] | int -%}
    {%- set last_closed_year = year if last_month[5:7] | int >= 8 else year - 1 -%}
    {{ month_column }}
    between date("2022-09-01") and date("{{ last_closed_year }}-08-01")
{% endmacro %}
