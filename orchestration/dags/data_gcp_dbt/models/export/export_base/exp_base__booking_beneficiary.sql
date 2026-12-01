{#
    Used individual bookings and amounts spent by the beneficiaries, by month of
    use, offer category and cell of residence (current address): department,
    QPV and urban / rural area (is_in_qpv, macro_density_label).

    Only these fine cells are published: regions, France and all categories
    are sums of the cells, made by the tools. No total is published, so that a
    masked cell cannot be recovered by subtraction; totals in external
    reporting.

    Bookings and amounts are not counts of people and cannot be perturbed: the
    low count rule of external_reporting__beneficiary_booking applies, on the
    distinct bookers since 2022 (sum of the new bookers). A row is masked when
    1 to 4 beneficiaries booked in the category in the cell, or when the cell
    has 1 to 19 bookers (category breakdown). Masked rows are NULL on every
    month.

    Same sources as external reporting: bookings of users missing from
    mrt_global__user_beneficiary (deleted, suspended, GRANT_FREE) are left out,
    categories of get_categories(), months from 2022 to the month before the
    run date.
#}
{% set last_month = (
    "date_trunc(date_sub(date('" ~ ds() ~ "'), interval 1 month), month)"
) %}
{% set min_bookers = 5 %}
{% set min_category_breakdown_bookers = 20 %}
{% set categories = get_categories() %}

with
    bookings as (
        select
            partition_month,
            department_name,
            is_in_qpv,
            macro_density_label,
            offer_category_id,
            sum(total_used_bookings) as total_used_bookings,
            sum(total_used_amount) as total_used_amount
        from {{ ref("metrics_booking__individual") }}
        where
            user_is_beneficiary
            and total_used_bookings > 0
            and department_name is not null
            and partition_month between date('2022-01-01') and {{ last_month }}
            and offer_category_id in (
                {% for category in categories %}
                    '{{ category.name }}'{% if not loop.last %},{% endif %}
                {% endfor %}
            )
        group by
            partition_month,
            department_name,
            is_in_qpv,
            macro_density_label,
            offer_category_id
    ),

    -- distinct bookers since 2022: the cell (offer_category_id null) and each
    -- category of the cell
    cell_bookers as (
        select
            department_name,
            is_in_qpv,
            macro_density_label,
            offer_category_id,
            sum(total_new_bookers) as total_bookers,
            sum(total_new_category_bookers) as total_category_bookers
        from {{ ref("metrics_booking__individual_bookers") }}
        where partition_month <= {{ last_month }} and department_name is not null
        group by
            grouping sets (
                (department_name, is_in_qpv, macro_density_label),
                (department_name, is_in_qpv, macro_density_label, offer_category_id)
            )
    ),

    low_count_cells as (
        select
            keys.department_name,
            keys.is_in_qpv,
            keys.macro_density_label,
            keys.offer_category_id,
            coalesce(cat.total_category_bookers, 0) between 1 and {{ min_bookers - 1 }}
            or coalesce(cell.total_bookers, 0)
            between 1 and {{ min_category_breakdown_bookers - 1 }} as is_low_count
        from
            (
                select distinct
                    department_name, is_in_qpv, macro_density_label, offer_category_id
                from bookings
            ) as keys
        left join
            cell_bookers as cell
            on keys.department_name = cell.department_name
            and keys.is_in_qpv = cell.is_in_qpv
            and keys.macro_density_label = cell.macro_density_label
            and cell.offer_category_id is null
        left join
            cell_bookers as cat
            on keys.department_name = cat.department_name
            and keys.is_in_qpv = cat.is_in_qpv
            and keys.macro_density_label = cat.macro_density_label
            and keys.offer_category_id = cat.offer_category_id
    )

select
    bookings.partition_month,
    cast(cast(rd.region_code as int64) as string) as region_code,
    if(rd.region_code is null, null, rd.region_name) as region_name,
    rd.num_dep as department_code,
    bookings.department_name,
    if(
        rd.num_dep is null, null, {{ territory_group("rd.num_dep") }}
    ) as territory_group,
    bookings.is_in_qpv,
    bookings.macro_density_label,
    bookings.offer_category_id,
    lc.is_low_count,
    if(lc.is_low_count, null, bookings.total_used_bookings) as total_used_bookings,
    if(lc.is_low_count, null, bookings.total_used_amount) as total_used_amount
from bookings
inner join
    low_count_cells as lc
    on bookings.department_name = lc.department_name
    and bookings.is_in_qpv = lc.is_in_qpv
    and bookings.macro_density_label = lc.macro_density_label
    and bookings.offer_category_id = lc.offer_category_id
left join
    {{ source("seed", "region_department") }} as rd
    on bookings.department_name = rd.dep_name
