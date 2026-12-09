{#
    Block institution_booking_collective_by_domain: collective bookings of the
    schools of the page in the school year shown, by artistic domain: the 5 first and
    « Autres ». A booking counts in each artistic domain of its offer: the share is the
    count of the artistic domain over the sum of the counts of the page, not over the
    number of bookings, so that the rows add up to 100 % (rounded to 0
    decimal(s)).
#}
{% set year = observatory_scholar_year() %}

with
    by_domain as (
        select
            td.territory_code,
            b.educational_domain_name as breakdown_code,
            b.educational_domain_name as breakdown_label,
            sum(b.total_collective_bookings) as breakdown_value
        from {{ ref("exp_base__institution_booking_collective_by_domain") }} as b
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on b.institution_department_code = td.department_code
        where
            b.scholar_year = "{{ year.scholar_year }}"
            and b.partition_month <= date("{{ year.last_month }}")
            and b.educational_domain_name is not null
        group by td.territory_code, b.educational_domain_name
    ),

    breakdown as ({{ observatory_breakdown("by_domain", 5, share_decimals=0) }})

select
    territory_code,
    date("{{ observatory_last_month() }}") as last_month,
    "{{ year.scholar_year }}" as scholar_year,
    item_rank,
    item_code,
    item_label,
    item_value,
    cast(item_share as int64) as item_share,
    grouped_labels
from breakdown
