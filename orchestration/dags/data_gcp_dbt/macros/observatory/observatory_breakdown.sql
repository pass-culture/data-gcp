{#
    Top n rows of a breakdown and one « Autres » row with the rest, by page.
    source_cte columns: territory_code, breakdown_code, breakdown_label,
    breakdown_value. Output: item_rank, item_code, item_label, item_value, item_share,
    grouped_labels. Rows are ranked by
    value (then code, so that ties are stable from one run to the next); share
    is the row value over the sum of the values of the page, rounded to
    share_decimals. The « Autres » row (item_rank n + 1, code autres) lists the
    labels it groups in grouped_labels; it is left out when with_other is
    false or when nothing is left.
#}
{% macro observatory_breakdown(source_cte, n, share_decimals=0, with_other=true) %}
    with
        ranked as (
            select
                territory_code,
                breakdown_code,
                breakdown_label,
                breakdown_value,
                row_number() over (
                    partition by territory_code
                    order by breakdown_value desc, breakdown_code asc
                ) as row_rank,
                sum(breakdown_value) over (partition by territory_code) as total_value
            from {{ source_cte }}
            where breakdown_value > 0
        )

    select
        territory_code,
        if(row_rank <= {{ n }}, row_rank, {{ n + 1 }}) as item_rank,
        if(row_rank <= {{ n }}, breakdown_code, "autres") as item_code,
        if(row_rank <= {{ n }}, breakdown_label, "Autres") as item_label,
        sum(breakdown_value) as item_value,
        round(
            100 * safe_divide(sum(breakdown_value), any_value(total_value)),
            {{ share_decimals }}
        ) as item_share,
        if(
            min(row_rank) <= {{ n }},
            cast([] as array<string>),
            array_agg(breakdown_label order by breakdown_value desc, breakdown_code asc)
        ) as grouped_labels
    from ranked
    {% if not with_other %} where row_rank <= {{ n }} {% endif %}
    group by territory_code, item_rank, item_code, item_label
{% endmacro %}
