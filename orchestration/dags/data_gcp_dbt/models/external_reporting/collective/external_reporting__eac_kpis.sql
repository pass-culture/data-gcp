{{ config(materialized="table") }}


{#
    aggregation tells consumers how to aggregate numerator and denominator over
    months: "flow" = sum the months, "stock" = take the last month (the value is
    already scholar year to date or a snapshot).

    Union of the KPI segments read by external_reporting__eac. Materialized as a
    table so that the statistical secret logic, which reads it several times, does
    not re-plan every segment (the segments are views in CI).

    is_secret_applicable selects the KPIs subject to the statistical secret: the
    bookings and amounts measured on the cultural partner (venue) geography. KPIs
    measured on the school geography (containing `_etablissements` in
    eac_offer_booking) and partner counts (public lists) are never masked.
#}
{% set models = {
    "eac_coverage": {"aggregation": "stock", "is_secret_applicable": "false"},
    "eac_credit_usage": {
        "aggregation": "stock",
        "is_secret_applicable": "false",
    },
    "eac_cultural_partner": {
        "aggregation": "stock",
        "is_secret_applicable": "false",
    },
    "eac_domain": {"aggregation": "flow", "is_secret_applicable": "false"},
    "eac_format": {"aggregation": "flow", "is_secret_applicable": "false"},
    "eac_offer_booking": {
        "aggregation": "flow",
        "is_secret_applicable": "strpos(segment.kpi_name, '_etablissements') = 0",
    },
    "eac_institution": {
        "aggregation": "stock",
        "is_secret_applicable": "false",
    },
} %}
{% for model, segment_config in models.items() %}
    {% if not loop.first %}
        union all
    {% endif %}
    select
        segment.partition_month,
        segment.updated_at,
        segment.dimension_name,
        segment.dimension_value,
        segment.kpi_name,
        coalesce(segment.numerator, 0) as numerator,
        coalesce(segment.denominator, 0) as denominator,
        coalesce(segment.kpi, 0) as kpi,
        ey.scholar_year,
        '{{ segment_config.aggregation }}' as aggregation,
        {{ segment_config.is_secret_applicable }} as is_secret_applicable
    from {{ ref("external_reporting__" ~ model) }} as segment
    left join
        {{ source("raw", "applicative_database_educational_year") }} as ey
        on segment.partition_month
        between date(ey.educational_year_beginning_date) and date(
            ey.educational_year_expiration_date
        )
    where
        segment.partition_month
        <= date_trunc(date_sub(date('{{ ds() }}'), interval 1 month), month)
        and segment.partition_month >= date('2022-01-01')
{% endfor %}
