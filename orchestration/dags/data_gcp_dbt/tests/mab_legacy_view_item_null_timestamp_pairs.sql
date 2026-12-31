{{ config(severity="warn") }}

-- Diagnostic only: legacy ViewItem rows can have no display timestamp.
-- They must not be zero-filled or assigned the sink decision timestamp.
select reco_call_id, viewed_item_id as item_id, count(*) as legacy_null_rows
from {{ ref("int_firebase__native_daily_item_viewed") }}
where
    reco_call_id is not null
    and viewed_item_id is not null
    and item_displayed_timestamp is null
    and tracking_version = "legacy"
    and event_date >= date_sub(current_date(), interval 60 day)
group by reco_call_id, viewed_item_id
