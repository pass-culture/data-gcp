{#- EAN-13 / ISBN helpers used to link offers to products by identifier. -#}
{#- Check digit of an EAN-13 from its first 12 digits (weights 1, 3, 1, 3...). -#}
{% macro ean13_check_digit(code) %}
    mod(
        10 - mod(
            {%- for position in range(1, 13) %}
                safe_cast(substr({{ code }}, {{ position }}, 1) as int64)
                * {{ 3 if position % 2 == 0 else 1 }}
                {{- " +" if not loop.last }}
            {%- endfor %},
            10
        ),
        10
    )
{% endmacro %}

{#- True when the code is 13 digits with a correct check digit; never null. -#}
{% macro ean13_is_valid(code) %}
    coalesce(
        regexp_contains({{ code }}, r'^[0-9]{13}$')
        and {{ ean13_check_digit(code) }}
        = safe_cast(substr({{ code }}, 13, 1) as int64),
        false
    )
{% endmacro %}

{#- EAN-13 (978 prefix) of a valid ISBN-10, null otherwise. The ISBN-10 check
    digit (weights 10 to 1, modulo 11, X = 10) must be correct. -#}
{% macro isbn10_to_ean13(code) %}
    case
        when
            regexp_contains(upper({{ code }}), r'^[0-9]{9}[0-9X]$')
            and mod(
                {%- for position in range(1, 10) %}
                    safe_cast(substr({{ code }}, {{ position }}, 1) as int64)
                    * {{ 11 - position }}
                    +
                {%- endfor %}
                if(
                    upper(substr({{ code }}, 10, 1)) = 'X',
                    10,
                    safe_cast(substr({{ code }}, 10, 1) as int64)
                ),
                11
            )
            = 0
        then
            concat(
                '978',
                substr({{ code }}, 1, 9),
                cast(
                    {{ ean13_check_digit("concat('978', substr(" ~ code ~ ", 1, 9))") }}
                    as string
                )
            )
    end
{% endmacro %}

{#- False for EAN-13 ranges that never identify a traded product: restricted
    and in-store codes (02, 04, 2), ISSN (977), coupons and receipts (98, 99). -#}
{% macro is_product_ean_prefix(code) %}
    not regexp_contains({{ code }}, r'^(02|04|2|977|98|99)')
{% endmacro %}
