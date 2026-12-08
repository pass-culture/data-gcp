{{ config(severity="warn") }}

-- Check of the availability history used by
-- ml_reco__training_data_item_feature_at_date: the offers bookable now in
-- snapshot__bookable_offer must be the offers flagged bookable in
-- int_applicative__offer. Returns one row when more than 2 % of the offers
-- differ (the snapshot runs once a day).
with
    snapshot_now as (
        select offer_id
        from {{ ref("snapshot__bookable_offer") }}
        where dbt_valid_to is null
    ),

    current_offers as (
        select offer_id from {{ ref("int_applicative__offer") }} where offer_is_bookable
    ),

    compared as (
        select
            coalesce(snapshot_now.offer_id, current_offers.offer_id) as offer_id,
            snapshot_now.offer_id is null or current_offers.offer_id is null as differs
        from snapshot_now
        full outer join
            current_offers on snapshot_now.offer_id = current_offers.offer_id
    ),

    rates as (
        select count(*) as offers, avg(cast(differs as int64)) as mismatch_rate
        from compared
    )

select *
from rates
where mismatch_rate > 0.02
