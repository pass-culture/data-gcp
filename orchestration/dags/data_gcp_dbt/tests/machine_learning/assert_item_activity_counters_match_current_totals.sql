{{ config(severity="warn") }}

-- Reconstruction check of ml_feat__item_activity_cumulative: the booking total
-- of each item's last active day must equal its non-cancelled bookings today.
-- Returns one row when more than 1 % of the items differ.
with
    last_totals as (
        select item_id, booking_cnt
        from {{ ref("ml_feat__item_activity_cumulative") }}
        qualify row_number() over (partition by item_id order by activity_date desc) = 1
    ),

    current_bookings as (
        select item_id, countif(not booking_is_cancelled) as booking_cnt
        from {{ ref("int_global__booking") }}
        where item_id is not null
        group by item_id
    ),

    rates as (
        select
            count(*) as items,
            avg(
                cast(
                    coalesce(last_totals.booking_cnt, 0)
                    != current_bookings.booking_cnt as int64
                )
            ) as mismatch_rate
        from current_bookings
        left join last_totals on current_bookings.item_id = last_totals.item_id
    )

select *
from rates
where mismatch_rate > 0.01
