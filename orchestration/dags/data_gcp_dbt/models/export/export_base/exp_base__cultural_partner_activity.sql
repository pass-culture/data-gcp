{#
    Active and cumulative activated cultural partners (venues) by month and venue
    geography, at the finest grain (municipality). Counts of establishments are
    out of scope of the statistical secret, which protects economic values of a
    business (revenue, amounts), and partner lists are public; venues are not
    people, so no cell key perturbation. Venue counts are
    additive across geographic cells (a venue has one location), so every tool
    sums these cells. EPN entities are not counted yet, as in metrics.
#}
{% set count_columns = [
    "total_active_partners_global",
    "total_active_partners_individual",
    "total_active_partners_collective",
    "total_active_partners_dual_part",
    "total_active_partners_individual_only",
    "total_active_partners_collective_only",
    "total_cumulative_activated_partners_global",
    "total_cumulative_activated_partners_individual",
    "total_cumulative_activated_partners_collective",
    "total_cumulative_activated_partners_dual_part",
    "total_cumulative_activated_partners_individual_only",
    "total_cumulative_activated_partners_collective_only",
    "total_partners_with_collective_offer",
] %}

select
    partition_month,
    partner_region_name,
    {{ insee_region_code("partner_region_code") }} as partner_region_code,
    partner_academy_name,
    partner_department_name,
    partner_department_code,
    partner_epci_code,
    partner_municipality_code,
    partner_is_in_qpv,
    partner_macro_density_label,
    partner_micro_density_label,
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
    partner_municipality_code,
    partner_is_in_qpv,
    partner_macro_density_label,
    partner_micro_density_label
