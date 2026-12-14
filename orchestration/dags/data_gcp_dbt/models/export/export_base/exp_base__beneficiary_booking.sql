{#
    Used individual bookings and amounts spent by the beneficiaries, by month of
    use, offer category and cell of residence (current address): department,
    QPV and density of the municipality (is_in_qpv, micro_density_label, 7 levels
    of the INSEE grid, and macro_density_label, urban / rural, which it implies).

    Bookings and amounts are not counts of people and cannot be perturbed: the
    low count rule of external reporting applies to the distinct bookers of the
    category since 2022 (sum of the new category bookers, which add up across
    cells: a beneficiary has one cell). A cell with 1 to 4 bookers is:
        - merged with the other cell of its QPV pair (is_in_qpv null) when
          external reporting gives the total of its density area
          (known_areas), which would otherwise give the cell by subtraction.
          The pair is then at least 5 bookers, as every municipality of a
          known area;
        - masked otherwise (is_low_count, figures NULL on every month).
    External reporting reads its national, region and department totals from
    these rows (external_reporting__beneficiary_booking): the tools publish the
    same numbers, and no masked cell is a published total minus the others.

    Same sources as external reporting: bookings of users missing from
    mrt_global__user_beneficiary (deleted, suspended, GRANT_FREE) are left out,
    categories of get_categories(), months from 2022 to the month before the
    run date.
#}
{% set last_month = (
    "date_trunc(date_sub(date('" ~ ds() ~ "'), interval 1 month), month)"
) %}
{% set min_bookers = 5 %}
{% set categories = get_categories() %}
{# under the low count rule #}
{% set is_low = "between 1 and " ~ (min_bookers - 1) %}

with
    bookings as (
        select
            partition_month,
            region_name,
            department_name,
            is_in_qpv,
            macro_density_label,
            micro_density_label,
            offer_category_id,
            sum(total_used_bookings) as total_used_bookings,
            sum(total_used_amount) as total_used_amount
        from {{ ref("metrics_beneficiary__booking") }}
        where
            user_is_beneficiary
            and total_used_bookings > 0
            and department_name is not null
            and partition_month
            between date('{{ var("EXPORT_START_DATE") }}') and {{ last_month }}
            and offer_category_id in (
                {% for category in categories %}
                    '{{ category.name }}'{% if not loop.last %},{% endif %}
                {% endfor %}
            )
        group by
            partition_month,
            region_name,
            department_name,
            is_in_qpv,
            macro_density_label,
            micro_density_label,
            offer_category_id
    ),

    -- distinct bookers of the category since 2022, by cell
    category_bookers as (
        select
            department_name,
            is_in_qpv,
            macro_density_label,
            micro_density_label,
            offer_category_id,
            sum(total_new_category_bookers) as total_category_bookers
        from {{ ref("metrics_beneficiary__first_booking") }}
        where partition_month <= {{ last_month }} and department_name is not null
        group by
            department_name,
            is_in_qpv,
            macro_density_label,
            micro_density_label,
            offer_category_id
    ),

    {#
        External reporting publishes the municipalities by category, masked
        under the rule: the total of a density area of the department
        (density is a property of the municipality) is known when none of its
        municipalities is masked.
    #}
    known_areas as (
        select
            department_name,
            macro_density_label,
            micro_density_label,
            offer_category_id,
            logical_and(
                coalesce(total_category_bookers not {{ is_low }}, true)
            ) as is_area_known
        from
            (
                select
                    department_name,
                    macro_density_label,
                    micro_density_label,
                    municipality_code,
                    offer_category_id,
                    sum(total_new_category_bookers) as total_category_bookers
                from {{ ref("metrics_beneficiary__first_booking") }}
                where
                    partition_month <= {{ last_month }}
                    and department_name is not null
                    and municipality_code is not null
                group by
                    department_name,
                    macro_density_label,
                    micro_density_label,
                    municipality_code,
                    offer_category_id
            )
        group by
            department_name, macro_density_label, micro_density_label, offer_category_id
    ),

    cells as (
        select
            keys.department_name,
            keys.is_in_qpv,
            keys.macro_density_label,
            keys.micro_density_label,
            keys.offer_category_id,
            coalesce(cb.total_category_bookers, 0) as cell_bookers,
            coalesce(ka.is_area_known, true) as is_area_known
        from
            (
                select distinct
                    department_name,
                    is_in_qpv,
                    macro_density_label,
                    micro_density_label,
                    offer_category_id
                from bookings
            ) as keys
        left join
            category_bookers as cb
            on keys.department_name = cb.department_name
            and keys.is_in_qpv = cb.is_in_qpv
            and keys.macro_density_label = cb.macro_density_label
            and keys.micro_density_label = cb.micro_density_label
            and keys.offer_category_id = cb.offer_category_id
        left join
            known_areas as ka
            on keys.department_name = ka.department_name
            and keys.macro_density_label = ka.macro_density_label
            and keys.micro_density_label = ka.micro_density_label
            and keys.offer_category_id = ka.offer_category_id
    ),

    breakdowns as (
        select
            *,
            is_area_known
            and logical_or(cell_bookers {{ is_low }}) over (
                partition by
                    department_name,
                    macro_density_label,
                    micro_density_label,
                    offer_category_id
            ) as is_pair_merged,
            not is_area_known and cell_bookers {{ is_low }} as is_low_count
        from cells
    ),

    merged as (
        select
            bookings.partition_month,
            bookings.region_name,
            bookings.department_name,
            bookings.macro_density_label,
            bookings.micro_density_label,
            bookings.offer_category_id,
            b.is_low_count,
            if(b.is_pair_merged, null, bookings.is_in_qpv) as is_in_qpv,
            sum(bookings.total_used_bookings) as total_used_bookings,
            sum(bookings.total_used_amount) as total_used_amount
        from bookings
        inner join
            breakdowns as b
            on bookings.department_name = b.department_name
            and bookings.is_in_qpv = b.is_in_qpv
            and bookings.macro_density_label = b.macro_density_label
            and bookings.micro_density_label = b.micro_density_label
            and bookings.offer_category_id = b.offer_category_id
        group by
            bookings.partition_month,
            bookings.region_name,
            bookings.department_name,
            bookings.macro_density_label,
            bookings.micro_density_label,
            bookings.offer_category_id,
            b.is_low_count,
            if(b.is_pair_merged, null, bookings.is_in_qpv)
    )

select
    merged.partition_month,
    cast(cast(rd.region_code as int64) as string) as region_code,
    merged.region_name,
    rd.num_dep as department_code,
    merged.department_name,
    if(
        rd.num_dep is null, null, {{ territory_group("rd.num_dep") }}
    ) as territory_group,
    merged.is_in_qpv,
    merged.macro_density_label,
    merged.micro_density_label,
    merged.offer_category_id,
    merged.is_low_count,
    if(merged.is_low_count, null, merged.total_used_bookings) as total_used_bookings,
    if(merged.is_low_count, null, merged.total_used_amount) as total_used_amount
from merged
left join
    {{ source("seed", "region_department") }} as rd
    on merged.department_name = rd.dep_name
