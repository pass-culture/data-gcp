{{
    config(
        materialized="table",
        partition_by={"field": "event_date", "data_type": "date"},
        cluster_by=["item_id"],
    )
}}

-- Item features at the date of each training event: one row per
-- (item, event date) of the click training data, every value computed only
-- from data before that date (no leakage):
-- - popularity: bookings, consultations, favourites in total, over 7 and 28
-- days (ml_feat__item_activity_cumulative);
-- - availability and price: bookable offers (snapshot__bookable_offer) and
-- their valid stocks (snapshot_raw__stock), known only after the snapshots
-- started (has_availability_history);
-- - age: days since the item's first offer, and since the work's release.
with
    -- Dates of the v2 clicks (ml_reco__two_tower_click_event, its whole window),
    -- plus the evaluation cutoff T for every item bookable just before T
    -- (candidates at T, see ml_reco__two_tower_eval_item).
    events as (
        select distinct item_id, event_date
        from {{ ref("ml_reco__two_tower_click_event") }}
        where event_date >= {{ two_tower_click_window_start() }}
        union distinct
        select distinct
            offer_item.item_id, {{ two_tower_eval_cutoff_date() }} as event_date
        from {{ ref("snapshot__bookable_offer") }} as bookable
        inner join
            {{ ref("int_applicative__offer_item_id") }} as offer_item
            on bookable.offer_id = offer_item.offer_id
        where
            bookable.dbt_valid_from < timestamp({{ two_tower_eval_cutoff_date() }})
            and (
                bookable.dbt_valid_to is null
                or bookable.dbt_valid_to
                >= timestamp({{ two_tower_eval_cutoff_date() }})
            )
    ),

    -- Popularity. Each (item, event date) needs the totals before D, D - 7 and
    -- D - 28. Lookup rows are merged with the item's running totals into one
    -- timeline: a lookup row takes the totals of the last day strictly before
    -- its date (on the same date, lookups sort before totals).
    lookups as (
        select item_id, event_date, 0 as days_back, event_date as at_date
        from events
        union all
        select
            item_id,
            event_date,
            7 as days_back,
            date_sub(event_date, interval 7 day) as at_date
        from events
        union all
        select
            item_id,
            event_date,
            28 as days_back,
            date_sub(event_date, interval 28 day) as at_date
        from events
    ),

    timeline as (
        select
            item_id,
            at_date,
            0 as row_kind,
            event_date,
            days_back,
            cast(
                null as struct<booking_cnt int64, consult_cnt int64, favorite_cnt int64>
            ) as totals
        from lookups
        union all
        select
            cumulative.item_id,
            cumulative.activity_date as at_date,
            1 as row_kind,
            cast(null as date) as event_date,
            cast(null as int64) as days_back,
            struct(
                cumulative.booking_cnt as booking_cnt,
                cumulative.consult_cnt as consult_cnt,
                cumulative.favorite_cnt as favorite_cnt
            ) as totals
        from {{ ref("ml_feat__item_activity_cumulative") }} as cumulative
        where cumulative.item_id in (select events.item_id from events)
    ),

    totals_timeline as (
        select
            item_id,
            event_date,
            days_back,
            row_kind,
            last_value(totals ignore nulls) over (
                partition by item_id
                order by at_date, row_kind
                rows between unbounded preceding and current row
            ) as totals
        from timeline
    ),

    totals_before as (
        select item_id, event_date, days_back, totals
        from totals_timeline
        where row_kind = 0
    ),

    popularity as (
        select
            item_id,
            event_date,
            max(if(days_back = 0, totals.booking_cnt, null)) as booking_before_d,
            max(if(days_back = 7, totals.booking_cnt, null)) as booking_before_d7,
            max(if(days_back = 28, totals.booking_cnt, null)) as booking_before_d28,
            max(if(days_back = 0, totals.consult_cnt, null)) as consult_before_d,
            max(if(days_back = 7, totals.consult_cnt, null)) as consult_before_d7,
            max(if(days_back = 28, totals.consult_cnt, null)) as consult_before_d28,
            max(if(days_back = 0, totals.favorite_cnt, null)) as favorite_before_d,
            max(if(days_back = 7, totals.favorite_cnt, null)) as favorite_before_d7,
            max(if(days_back = 28, totals.favorite_cnt, null)) as favorite_before_d28
        from totals_before
        group by item_id, event_date
    ),

    -- Availability and price at D.
    item_offers as (
        select offer_item.offer_id, offer_item.item_id
        from {{ ref("int_applicative__offer_item_id") }} as offer_item
        where offer_item.item_id in (select events.item_id from events)
    ),

    bookable_history_start as (
        select min(dbt_valid_from) as started_at
        from {{ ref("snapshot__bookable_offer") }}
    ),

    stock_history_start as (
        select min(dbt_valid_from) as started_at from {{ ref("snapshot_raw__stock") }}
    ),

    availability_history_start as (
        select
            greatest(
                bookable_history_start.started_at, stock_history_start.started_at
            ) as started_at
        from bookable_history_start
        cross join stock_history_start
    ),

    bookable_offers_at_date as (
        select events.item_id, events.event_date, item_offers.offer_id
        from events
        inner join item_offers on events.item_id = item_offers.item_id
        inner join
            {{ ref("snapshot__bookable_offer") }} as bookable
            on item_offers.offer_id = bookable.offer_id
            and bookable.dbt_valid_from < timestamp(events.event_date)
            and (
                bookable.dbt_valid_to is null
                or bookable.dbt_valid_to >= timestamp(events.event_date)
            )
    ),

    stocks_at_date as (
        select
            bookable_offers_at_date.item_id,
            bookable_offers_at_date.event_date,
            stock.stock_price,
            stock.stock_beginning_date
        from bookable_offers_at_date
        inner join
            {{ ref("snapshot_raw__stock") }} as stock
            on bookable_offers_at_date.offer_id = stock.offer_id
            and stock.dbt_valid_from < timestamp(bookable_offers_at_date.event_date)
            and (
                stock.dbt_valid_to is null
                or stock.dbt_valid_to >= timestamp(bookable_offers_at_date.event_date)
            )
        where
            not coalesce(stock.stock_is_soft_deleted, false)
            and (
                stock.stock_booking_limit_date is null
                or timestamp(stock.stock_booking_limit_date)
                >= timestamp(bookable_offers_at_date.event_date)
            )
            and (
                stock.stock_beginning_date is null
                or timestamp(stock.stock_beginning_date)
                >= timestamp(bookable_offers_at_date.event_date)
            )
    ),

    availability as (
        select item_id, event_date, count(distinct offer_id) as n_bookable_offers
        from bookable_offers_at_date
        group by item_id, event_date
    ),

    prices as (
        select
            item_id,
            event_date,
            min(stock_price) as min_price,
            min(stock_beginning_date) as next_event_at
        from stocks_at_date
        group by item_id, event_date
    ),

    -- Age: first offer of the item, release date of the work (fixed values).
    item_dates as (
        select
            item_offers.item_id,
            min(offer.offer_creation_date) as first_offer_date,
            min(date(offer.release_date)) as release_date
        from item_offers
        inner join
            {{ ref("int_applicative__offer") }} as offer
            on item_offers.offer_id = offer.offer_id
        group by item_offers.item_id
    )

select
    events.item_id,
    events.event_date,
    prices.min_price,
    coalesce(popularity.booking_before_d, 0) as item_booking_cnt,
    coalesce(popularity.booking_before_d, 0)
    - coalesce(popularity.booking_before_d7, 0) as item_booking_7d,
    coalesce(popularity.booking_before_d, 0)
    - coalesce(popularity.booking_before_d28, 0) as item_booking_28d,
    coalesce(popularity.consult_before_d, 0) as item_consult_cnt,
    coalesce(popularity.consult_before_d, 0)
    - coalesce(popularity.consult_before_d7, 0) as item_consult_7d,
    coalesce(popularity.consult_before_d, 0)
    - coalesce(popularity.consult_before_d28, 0) as item_consult_28d,
    coalesce(popularity.favorite_before_d, 0) as item_favorite_cnt,
    coalesce(popularity.favorite_before_d, 0)
    - coalesce(popularity.favorite_before_d7, 0) as item_favorite_7d,
    coalesce(popularity.favorite_before_d, 0)
    - coalesce(popularity.favorite_before_d28, 0) as item_favorite_28d,
    if(
        item_dates.first_offer_date < events.event_date,
        date_diff(events.event_date, item_dates.first_offer_date, day),
        null
    ) as item_age_days,
    date_diff(events.event_date, item_dates.release_date, day) as work_age_days,
    item_dates.release_date is not null as has_release_date,
    coalesce(availability.n_bookable_offers, 0) as n_bookable_offers,
    coalesce(availability.n_bookable_offers, 0) > 0 as has_bookable_offer,
    prices.min_price = 0 as is_free,
    date_diff(date(prices.next_event_at), events.event_date, day) as days_to_next_event,
    timestamp(events.event_date)
    > availability_history_start.started_at as has_availability_history
from events
cross join availability_history_start
left join
    popularity
    on events.item_id = popularity.item_id
    and events.event_date = popularity.event_date
left join
    availability
    on events.item_id = availability.item_id
    and events.event_date = availability.event_date
left join
    prices on events.item_id = prices.item_id and events.event_date = prices.event_date
left join item_dates on events.item_id = item_dates.item_id
