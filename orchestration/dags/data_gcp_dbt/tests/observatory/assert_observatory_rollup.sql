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

with
    pages as (
        select distinct territory_code
        from {{ ref("exp_observatory__territory_department") }}
    ),

    children as (
        select "FR" as parent_code, territory_code as child_code
        from pages
        where territory_code like "R%" or territory_code = "COM"
        union all
        select region.territory_code as parent_code, department.territory_code
        from {{ ref("exp_observatory__territory_department") }} as region
        inner join
            {{ ref("exp_observatory__territory_department") }} as department
            on department.territory_code = concat("D", region.department_code)
        where region.territory_code like "R%"
    )

{% for model, column in checks %}
    {% if not loop.first %}
        union all
    {% endif %}
    select
        "{{ model }}.{{ column }}" as checked,
        children.parent_code as territory_code,
        parent_values.{{ column }} as page_value,
        sum(child_values.{{ column }}) as children_sum
    from children
    inner join
        {{ ref(model) }} as parent_values
        on children.parent_code = parent_values.territory_code
    inner join
        {{ ref(model) }} as child_values
        on children.child_code = child_values.territory_code
    group by children.parent_code, parent_values.{{ column }}
    having parent_values.{{ column }} != sum(child_values.{{ column }})
{% endfor %}
