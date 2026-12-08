{{ config(materialized="table", cluster_by=["item_id"]) }}

-- Running totals of ml_feat__item_activity_daily, one row per item and active
-- day: the totals at the end of activity_date. A count "before date D" is the
-- last row with activity_date < D; a count over [D - n, D - 1] is the
-- difference of the totals before D and before D - n.
select
    item_id,
    activity_date,
    sum(n_bookings_created - n_bookings_cancelled) over item_timeline as booking_cnt,
    sum(n_bookings_created) over item_timeline as booking_created_cnt,
    sum(n_consult_offer) over item_timeline as consult_cnt,
    sum(n_favorites) over item_timeline as favorite_cnt
from {{ ref("ml_feat__item_activity_daily") }}
window
    item_timeline as (
        partition by item_id
        order by activity_date
        rows between unbounded preceding and current row
    )
