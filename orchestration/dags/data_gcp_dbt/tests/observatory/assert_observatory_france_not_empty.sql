{#
    A France total of 0 is always a missing source (e.g. no history of bookable
    offers), never a real figure.
#}
{% set checks = [
    ("exp_observatory__beneficiary", "total_beneficiaries"),
    ("exp_observatory__beneficiary", "total_actual_beneficiaries"),
    ("exp_observatory__beneficiary_booking", "total_used_bookings"),
    (
        "exp_observatory__cultural_partner_activity",
        "total_active_partners_global",
    ),
    ("exp_observatory__cultural_partner_activity_by_type", "item_value"),
    ("exp_observatory__cultural_partner_booking", "total_bookings"),
    (
        "exp_observatory__cultural_partner_booking",
        "total_collective_bookings",
    ),
    ("exp_observatory__diversity", "total_expired_deposit_beneficiaries"),
    ("exp_observatory__diversity_by_category", "item_value"),
    ("exp_observatory__institution_activity", "total_engaged_institutions"),
    ("exp_observatory__institution_activity", "total_collective_bookings"),
    (
        "exp_observatory__institution_booking_collective_by_domain",
        "item_value",
    ),
    (
        "exp_observatory__institution_booking_collective_by_format",
        "item_value",
    ),
    ("exp_observatory__student_coverage", "total_engaged_students"),
] %}

{% for model, column in checks %}
    {% if not loop.first %}
        union all
    {% endif %}
    select "{{ model }}.{{ column }}" as checked, max({{ column }}) as france_value
    from {{ ref(model) }}
    where territory_code = "FR"
    having coalesce(max({{ column }}), 0) = 0
{% endfor %}
