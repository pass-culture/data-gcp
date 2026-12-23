{% macro is_valid_isbn13(isbn) %}
    {#-
        True for a real ISBN-13: 13 digits, prefix 978 or 979, valid check digit
        (sum of the digits weighted 1, 3, 1, 3... is a multiple of 10). 979-0 is
        left out: it is the ISMN range (sheet music), not books. False when null.
    -#}
    (
        coalesce(regexp_contains({{ isbn }}, r'^(978[0-9]|979[1-9])[0-9]{9}$'), false)
        and mod(
            {% for position in range(1, 14) %}
                coalesce(safe_cast(substr({{ isbn }}, {{ position }}, 1) as int64), 0)
                * {{ 1 if position % 2 == 1 else 3 }}
                {% if not loop.last %} + {% endif %}
            {% endfor %},
            10
        )
        = 0
    )
{% endmacro %}
