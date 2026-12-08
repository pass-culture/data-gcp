{{ config(materialized="table", cluster_by=["user_id"]) }}

-- Running totals of ml_feat__user_activity_daily, one row per user and active
-- day: the totals at the end of activity_date. A counter "before date D" is the
-- last row with activity_date < D (as-of join): no data from D or later.
select
    user_id,
    activity_date,
    sum(n_bookings_created - n_bookings_cancelled) over user_timeline as booking_cnt,
    sum(n_bookings_created) over user_timeline as booking_created_cnt,
    sum(n_favorites) over user_timeline as favorite_cnt,
    sum(n_consult_offer) over user_timeline as consult_cnt,
    sum(n_sessions) over user_timeline as session_cnt,
    countif(has_app_session) over user_timeline as active_days
from {{ ref("ml_feat__user_activity_daily") }}
window
    user_timeline as (
        partition by user_id
        order by activity_date
        rows between unbounded preceding and current row
    )
