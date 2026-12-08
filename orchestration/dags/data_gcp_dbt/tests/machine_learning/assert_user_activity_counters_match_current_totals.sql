{{ config(severity="warn") }}

-- Reconstruction check of ml_feat__user_activity_cumulative: the totals of each
-- user's last
-- active day must equal today's totals of the reference models (non-cancelled
-- bookings of
-- mrt_global__user_beneficiary; favourites and consultations of
-- firebase_aggregated_users).
-- Returns one row when more than 1 % of the users differ on a counter.
with
    last_totals as (
        select user_id, booking_cnt, favorite_cnt, consult_cnt
        from {{ ref("ml_feat__user_activity_cumulative") }}
        qualify row_number() over (partition by user_id order by activity_date desc) = 1
    ),

    bookings as (
        select
            beneficiary.user_id,
            coalesce(last_totals.booking_cnt, 0) != coalesce(
                beneficiary.total_non_cancelled_individual_bookings, 0
            ) as booking_differs
        from {{ ref("mrt_global__user_beneficiary") }} as beneficiary
        left join last_totals on beneficiary.user_id = last_totals.user_id
    ),

    app as (
        select
            aggregated.user_id,
            coalesce(last_totals.favorite_cnt, 0)
            != coalesce(aggregated.has_added_offer_to_favorites, 0) as favorite_differs,
            coalesce(last_totals.consult_cnt, 0)
            != coalesce(aggregated.consult_offer, 0) as consult_differs
        from {{ ref("firebase_aggregated_users") }} as aggregated
        left join last_totals on aggregated.user_id = last_totals.user_id
    ),

    booking_rate as (
        select avg(cast(booking_differs as int64)) as booking_mismatch_rate
        from bookings
    ),

    app_rates as (
        select
            avg(cast(favorite_differs as int64)) as favorite_mismatch_rate,
            avg(cast(consult_differs as int64)) as consult_mismatch_rate
        from app
    ),

    rates as (
        select
            booking_rate.booking_mismatch_rate,
            app_rates.favorite_mismatch_rate,
            app_rates.consult_mismatch_rate
        from booking_rate
        cross join app_rates
    )

select *
from rates
where
    greatest(booking_mismatch_rate, favorite_mismatch_rate, consult_mismatch_rate)
    > 0.01
