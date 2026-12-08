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

-- Daily activity per user, one row per user and active day (sparse): the basis
-- of any counter "before date D", without leakage.
-- - bookings: creation and cancellation dates of the bookings themselves;
-- - sessions, favourites, consultations: app sessions (firebase_visits),
-- counted on the day the session started.
-- Each run rewrites the last days (late cancellations land on their own date).
{% set lookback_days = 3 %}

with
    bookings_created as (
        select
            user_id,
            date(booking_creation_date) as activity_date,
            count(*) as n_bookings_created,
            0 as n_bookings_cancelled,
            0 as n_sessions,
            0 as n_favorites,
            0 as n_consult_offer
        from {{ ref("int_global__booking") }}
        where
            user_id is not null and booking_creation_date is not null
            {% if is_incremental() %}
                and date(booking_creation_date)
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by user_id, activity_date
    ),

    bookings_cancelled as (
        select
            user_id,
            date(booking_cancellation_date) as activity_date,
            0 as n_bookings_created,
            count(*) as n_bookings_cancelled,
            0 as n_sessions,
            0 as n_favorites,
            0 as n_consult_offer
        from {{ ref("int_global__booking") }}
        where
            user_id is not null and booking_cancellation_date is not null
            {% if is_incremental() %}
                and date(booking_cancellation_date)
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by user_id, activity_date
    ),

    sessions as (
        select
            user_id,
            first_event_date as activity_date,
            0 as n_bookings_created,
            0 as n_bookings_cancelled,
            count(*) as n_sessions,
            coalesce(sum(nb_add_to_favorites), 0) as n_favorites,
            coalesce(sum(nb_consult_offer), 0) as n_consult_offer
        from {{ ref("firebase_visits") }}
        where
            user_id is not null and first_event_date is not null
            {% if is_incremental() %}
                and first_event_date
                >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
            {% endif %}
        group by user_id, activity_date
    ),

    activity as (
        select *
        from bookings_created
        union all
        select *
        from bookings_cancelled
        union all
        select *
        from sessions
    )

select
    user_id,
    activity_date,
    sum(n_bookings_created) as n_bookings_created,
    sum(n_bookings_cancelled) as n_bookings_cancelled,
    sum(n_sessions) as n_sessions,
    sum(n_favorites) as n_favorites,
    sum(n_consult_offer) as n_consult_offer,
    sum(n_sessions) > 0 as has_app_session
from activity
group by user_id, activity_date
