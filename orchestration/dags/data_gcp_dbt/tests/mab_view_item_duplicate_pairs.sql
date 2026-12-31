{{ config(severity="warn") }}

-- Diagnostic only: surface duplicate ViewItem source rows per the ADR join key.
-- This does not choose a deduplication rule for the reward pipeline.
select reco_call_id, viewed_item_id as item_id, count(*) as view_item_rows
from {{ ref("int_firebase__native_daily_item_viewed") }}
where
    reco_call_id is not null
    and viewed_item_id is not null
    and event_date >= date_sub(current_date(), interval 60 day)
group by reco_call_id, viewed_item_id
having count(*) > 1
