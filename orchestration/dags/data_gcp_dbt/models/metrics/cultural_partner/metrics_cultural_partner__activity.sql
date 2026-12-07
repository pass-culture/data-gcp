{#
    int_kpi__cultural_partner_activity also splits the cells by QPV and density of the venue
    (read by export_base); summed back here to the grain of the cohorts.
#}
{% set count_columns = [
    "total_active_partners_individual",
    "total_active_partners_collective",
    "total_active_partners_global",
    "total_active_partners_dual_part",
    "total_active_partners_individual_only",
    "total_active_partners_collective_only",
    "total_cumulative_activated_partners_individual",
    "total_cumulative_activated_partners_collective",
    "total_cumulative_activated_partners_global",
    "total_cumulative_activated_partners_individual_only",
    "total_cumulative_activated_partners_collective_only",
    "total_cumulative_activated_partners_dual_part",
    "total_partners_with_collective_offer",
] %}

with
    activity as (
        select
            partition_month,
            partner_region_name,
            partner_region_code,
            partner_academy_name,
            partner_department_name,
            partner_department_code,
            partner_epci_code,
            partner_city_code,
            partner_municipality_code,
            {% for column in count_columns %}
                sum({{ column }}) as {{ column }}{% if not loop.last %},{% endif %}
            {% endfor %}
        from {{ ref("int_kpi__cultural_partner_activity") }}
        group by
            partition_month,
            partner_region_name,
            partner_region_code,
            partner_academy_name,
            partner_department_name,
            partner_department_code,
            partner_epci_code,
            partner_city_code,
            partner_municipality_code
    )

select
    m.partition_month,
    m.partner_region_name,
    m.partner_region_code,
    m.partner_academy_name,
    m.partner_department_name,
    m.partner_department_code,
    m.partner_epci_code,
    m.partner_city_code,
    m.partner_municipality_code,
    m.total_active_partners_individual,
    m.total_active_partners_collective,
    m.total_active_partners_global,
    m.total_active_partners_dual_part,
    m.total_active_partners_individual_only,
    m.total_active_partners_collective_only,
    m.total_cumulative_activated_partners_individual,
    m.total_cumulative_activated_partners_collective,
    m.total_cumulative_activated_partners_global,
    m.total_cumulative_activated_partners_individual_only,
    m.total_cumulative_activated_partners_collective_only,
    m.total_cumulative_activated_partners_dual_part,
    m.total_partners_with_collective_offer,
    coalesce(s.total_offerers_created_by_cohort, 0) as total_offerers_created_by_cohort,
    coalesce(
        s.total_activated_offerer_consultation_or_adage_30d_by_cohort, 0
    ) as total_activated_offerer_consultation_or_adage_30d_by_cohort,
    coalesce(
        s.total_activated_offerer_offer_or_adage_30d_by_cohort, 0
    ) as total_activated_offerer_offer_or_adage_30d_by_cohort,
    coalesce(
        s.total_activated_offerer_global_30d_by_cohort, 0
    ) as total_activated_offerer_global_30d_by_cohort,
    coalesce(
        s.total_activated_offerer_individual_30d_by_cohort, 0
    ) as total_activated_offerer_individual_30d_by_cohort,
    coalesce(
        s.total_activated_offerer_collective_30d_by_cohort, 0
    ) as total_activated_offerer_collective_30d_by_cohort
from activity as m
left join
    {{ ref("int_kpi__cultural_partner_activation_cohorts") }} as s
    on m.partition_month = s.partition_month
    and m.partner_city_code = s.partner_city_code
    and m.partner_municipality_code = s.partner_municipality_code
    and m.partner_epci_code = s.partner_epci_code
    and m.partner_department_code = s.partner_department_code
    and m.partner_region_code = s.partner_region_code
