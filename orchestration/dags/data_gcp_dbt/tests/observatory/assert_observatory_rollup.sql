-- Every page total is a sum of department cells: a region equals the sum of
-- its departments, and France the sum of its regions, overseas regions and COM
{% set checks = [
    ("exp_observatory__beneficiary", "total_beneficiaries"),
    ("exp_observatory__beneficiary", "total_actual_beneficiaries"),
    (
        "exp_observatory__cultural_partner_activity",
        "total_active_partners_global",
    ),
    ("exp_observatory__diversity", "total_expired_deposit_beneficiaries"),
    ("exp_observatory__institution_activity", "total_institutions"),
    ("exp_observatory__institution_activity", "total_collective_bookings"),
] %}

{% for model, column in checks %}
    {% if not loop.first %}
        union all
    {% endif %}
    select
        "{{ model }}.{{ column }}" as checked,
        parent.territory_code,
        parent_values.{{ column }} as page_value,
        sum(child_values.{{ column }}) as children_sum
    from {{ ref("exp_observatory__territory") }} as parent
    cross join unnest(parent.children_codes) as child_code
    inner join
        {{ ref(model) }} as parent_values
        on parent.territory_code = parent_values.territory_code
    inner join
        {{ ref(model) }} as child_values on child_code = child_values.territory_code
    group by parent.territory_code, parent_values.{{ column }}
    having parent_values.{{ column }} != sum(child_values.{{ column }})
{% endfor %}
