{#- GTL ids have 8 digits; the backend drops the leading 0 of some ids (02050208 -> 2050208). -#}
{% macro normalize_gtl_id(gtl_id) %}
    case
        when length(cast({{ gtl_id }} as string)) = 7
        then concat('0', cast({{ gtl_id }} as string))
        else cast({{ gtl_id }} as string)
    end
{% endmacro %}
