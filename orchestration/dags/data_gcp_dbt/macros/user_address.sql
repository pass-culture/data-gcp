{% macro user_full_address(address, postal_code, city) %}
    {#
    The address string sent to the geocoding job and stored as
    raw.user_address.user_full_address. Geocoding results are matched on
    (user_id, this string): every model that looks a geocode up must build the
    string with this macro.
#}
    trim(
        concat(
            replace(replace({{ address }}, '\\r', ''), '\\n', ''),
            ' ',
            {{ postal_code }},
            ' ',
            {{ city }}
        )
    )
{% endmacro %}

{% macro postal_code_to_department_code(postal_code) %}
    {#
    Department code of a French postal code, overseas collectivities and Corsica
    included. NULL when the postal code is NULL.
#}
    case
        when {{ postal_code }} = "97150"
        then "978"
        when {{ postal_code }} = "97133"
        then "977"
        when left({{ postal_code }}, 3) = "978"
        then "974"
        when left({{ postal_code }}, 2) in ("97", "98")
        then left({{ postal_code }}, 3)
        when left({{ postal_code }}, 3) in ("200", "201", "209", "205")
        then "2A"
        when left({{ postal_code }}, 3) in ("202", "206")
        then "2B"
        else left({{ postal_code }}, 2)
    end
{% endmacro %}
