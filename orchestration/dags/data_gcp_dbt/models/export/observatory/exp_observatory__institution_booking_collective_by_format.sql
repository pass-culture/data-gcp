{#
    Block institution_booking_collective_by_format: collective bookings of the
    schools of the page in the school year shown, by format: the 5 first and
    « Autres ». A booking counts in each format of its offer: the share is the
    count of the format over the sum of the counts of the page, not over the
    number of bookings, so that the rows add up to 100 % (rounded to 1
    decimal(s)).
#}
{% set year = observatory_scholar_year() %}

with
    by_format as (
        select
            td.territory_code,
            b.collective_offer_format as breakdown_code,
            {{ observatory_format_label("b.collective_offer_format") }}
            as breakdown_label,
            sum(b.total_collective_bookings) as breakdown_value
        from {{ ref("exp_base__institution_booking_collective_by_format") }} as b
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on b.institution_department_code = td.department_code
        where
            b.scholar_year = "{{ year.scholar_year }}"
            and b.partition_month <= date("{{ year.last_month }}")
            and b.collective_offer_format is not null
        group by td.territory_code, b.collective_offer_format
    ),

    breakdown as ({{ observatory_breakdown("by_format", 5, share_decimals=1) }})

select
    territory_code,
    date("{{ observatory_last_month() }}") as last_month,
    "{{ year.scholar_year }}" as scholar_year,
    item_rank,
    item_code,
    item_label,
    item_value,
    item_share,
    grouped_labels
from breakdown
