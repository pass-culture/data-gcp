{{
    config(
        **custom_incremental_config(
            incremental_strategy="insert_overwrite",
            partition_by={"field": "event_date", "data_type": "date"},
            cluster_by=["user_id"],
            on_schema_change="append_new_columns",
            require_partition_filter=false,
        )
    )
}}

-- Clicks (Firebase ConsultOffer) of the two-tower v2 pipeline, one row per user,
-- item and click time slot: same clicks as ml_reco__training_data_click, but
-- over two_tower_click_history_months (default 25) instead of 6 months, and
-- without its filter on current user features (v2 values features at the date
-- of each click). Incremental: a full refresh loads the whole window, each run
-- rewrites the last days. Readers keep the window with
-- event_date >= two_tower_click_window_start().
{% set lookback_days = 3 %}

select distinct
    native_events.event_date,
    native_events.user_id,
    offers.item_id,
    extract(hour from native_events.event_timestamp) as event_hour,
    extract(dayofweek from native_events.event_timestamp) as event_day,
    extract(month from native_events.event_timestamp) as event_month
from {{ ref("int_firebase__native_event") }} as native_events
inner join
    {{ ref("mrt_global__offer") }} as offers on native_events.offer_id = offers.offer_id
where
    native_events.event_name = "ConsultOffer"
    and native_events.user_id is not null
    and native_events.offer_id is not null
    and native_events.offer_id != "NaN"
    {% if is_incremental() %}
        and native_events.event_date
        >= date_sub(date("{{ ds() }}"), interval {{ lookback_days }} day)
    {% else %} and native_events.event_date >= {{ two_tower_click_window_start() }}
    {% endif %}
