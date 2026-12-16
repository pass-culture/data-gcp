{% macro insee_region_code(region_code_column) %}
    {#-
        Region code of the published exports (vidoc, data.gouv.fr, observatory) as
        an INSEE COG string, zero-padded to two digits ('01' for Guadeloupe, '11'
        for Île-de-France). Rows without a region (non-localised, overseas
        collectivities) get null, never the internal "-1" code.
        Takes a float, integer or string column: the base keeps the type of its
        source (float from the seed region_department, string from the geolocation
        models).
    -#}
    if(
        safe_cast({{ region_code_column }} as float64) >= 0,
        lpad(
            cast(
                cast(safe_cast({{ region_code_column }} as float64) as int64) as string
            ),
            2,
            "0"
        ),
        null
    )
{% endmacro %}
