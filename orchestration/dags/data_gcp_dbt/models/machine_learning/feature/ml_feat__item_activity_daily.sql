{{
    config(
        **custom_incremental_config(
            incremental_strategy="insert_overwrite",
            partition_by={"field": "activity_date", "data_type": "date"},
            on_schema_change="append_new_columns",
            require_partition_filter=false,
        )
    )
}}

-- Daily activity per item, one row per item and active day (sparse): the basis
-- of any popularity counter "before date D", without leakage.
-- - bookings: creation and cancellation dates of the bookings themselves;
-- - consultations: daily offer consultations (Firebase ConsultOffer);
-- - favourites: HasAddedOfferToFavorites events (removed favourites included).
-- Each run rewrites the last days (late cancellations land on their own date).
{% set lookback_days = 3 %}

with
    bookings_created as (
        select
            item_id,
            date(booking_creation_date) as activity_date,
            count(*) as n_bookings_created,
            0 as n_bookings_cancelled,
            0 as n_consult_offer,
            0 as n_favorites
        from {{ ref("int_global__booking") }}
        where
            item_id is not null and booking_creation_date is not null
            {% if is_incremental() %}
                and date(booking_creation_date)
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by item_id, activity_date
    ),

    bookings_cancelled as (
        select
            item_id,
            date(booking_cancellation_date) as activity_date,
            0 as n_bookings_created,
            count(*) as n_bookings_cancelled,
            0 as n_consult_offer,
            0 as n_favorites
        from {{ ref("int_global__booking") }}
        where
            item_id is not null and booking_cancellation_date is not null
            {% if is_incremental() %}
                and date(booking_cancellation_date)
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by item_id, activity_date
    ),

    consultations as (
        select
            item_id,
            event_date as activity_date,
            0 as n_bookings_created,
            0 as n_bookings_cancelled,
            sum(nb_daily_consult) as n_consult_offer,
            0 as n_favorites
        from {{ ref("int_firebase__native_daily_offer_consultation") }}
        where
            item_id is not null
            {% if is_incremental() %}
                and event_date
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by item_id, activity_date
    ),

    favorites as (
        select
            offer_item.item_id,
            event.event_date as activity_date,
            0 as n_bookings_created,
            0 as n_bookings_cancelled,
            0 as n_consult_offer,
            count(*) as n_favorites
        from {{ ref("int_firebase__native_event") }} as event
        inner join
            {{ ref("int_applicative__offer_item_id") }} as offer_item
            on event.offer_id = offer_item.offer_id
        where
            event.event_name = "HasAddedOfferToFavorites"
            and event.offer_id is not null
            and event.offer_id != "NaN"
            {% if is_incremental() %}
                and event.event_date
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% else %}
                -- the source requires a partition filter: the whole history
                and event.event_date >= "2018-01-01"
            {% endif %}
        group by offer_item.item_id, activity_date
    ),

    activity as (
        select *
        from bookings_created
        union all
        select *
        from bookings_cancelled
        union all
        select *
        from consultations
        union all
        select *
        from favorites
    )

select
    item_id,
    activity_date,
    sum(n_bookings_created) as n_bookings_created,
    sum(n_bookings_cancelled) as n_bookings_cancelled,
    sum(n_consult_offer) as n_consult_offer,
    sum(n_favorites) as n_favorites
from activity
group by item_id, activity_date
