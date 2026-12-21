{#
    Breakdowns with « Autres » cover the whole: their shares add up to 100, give
    or take the rounding of their 6 rows (half a unit each).
#}
{% set checks = [
    ("exp_observatory__beneficiary_booking", 3),
    ("exp_observatory__institution_booking_collective_by_domain", 3),
    ("exp_observatory__institution_booking_collective_by_format", 0.3),
] %}

{% for model, tolerance in checks %}
    {% if not loop.first %}
        union all
    {% endif %}
    select "{{ model }}" as checked, territory_code, sum(item_share) as total_share
    from {{ ref(model) }}
    group by territory_code
    having abs(sum(item_share) - 100) > {{ tolerance }} + 0.001
{% endfor %}
