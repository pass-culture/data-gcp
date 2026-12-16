{#
    Every region code published by the exports is an INSEE COG code of the
    referential, as a two-digit string ('01' for Guadeloupe); rows without a
    region carry null (macro insee_region_code). Catches a model that skips
    the macro (float, '1' instead of '01', or the internal '-1' code).
#}
{% set columns = [
    ("exp_base__beneficiary", "region_code", "true"),
    ("exp_base__beneficiary_booking", "region_code", "true"),
    ("exp_base__beneficiary_coverage", "region_code", "true"),
    ("exp_base__diversity", "region_code", "true"),
    ("exp_base__diversity_by_category", "region_code", "true"),
    ("exp_base__population_coverage", "region_code", "true"),
    ("exp_base__student_coverage", "region_code", "true"),
    ("exp_base__institution_activity", "region_code", "true"),
    (
        "exp_base__institution_booking_collective",
        "institution_region_code",
        "true",
    ),
    (
        "exp_base__institution_booking_collective_by_domain",
        "institution_region_code",
        "true",
    ),
    (
        "exp_base__institution_booking_collective_by_format",
        "institution_region_code",
        "true",
    ),
    ("exp_base__cultural_partner_activity", "partner_region_code", "true"),
    (
        "exp_base__cultural_partner_activity_by_type",
        "partner_region_code",
        "true",
    ),
    (
        "exp_base__cultural_partner_offer_collective",
        "venue_region_code",
        "true",
    ),
    ("exp_base__cultural_partner_booking_individual", "region_code", "true"),
    ("exp_base__cultural_partner_booking_collective", "region_code", "true"),
    (
        "exp_base__cultural_partner_booking_individual",
        "territory_code",
        "territory_level = 'REG'",
    ),
    (
        "exp_base__cultural_partner_booking_collective",
        "territory_code",
        "territory_level = 'REG'",
    ),
    ("exp_vidoc__cultural_partner_list", "partner_region_code", "true"),
] %}

with
    referential as (
        select distinct region_code
        from {{ ref("int_seed__region_department") }}
        where region_code is not null
    )

{% for model, column, condition in columns %}
    select distinct
        "{{ model }}" as model_name,
        "{{ column }}" as column_name,
        cast(t.{{ column }} as string) as region_code
    from {{ ref(model) }} as t
    left join referential as r on cast(t.{{ column }} as string) = r.region_code
    where {{ condition }} and t.{{ column }} is not null and r.region_code is null
    {% if not loop.last %}
        union all
    {% endif %}
{% endfor %}
