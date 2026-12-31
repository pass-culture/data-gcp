{{ config(severity="warn") }}

-- Diagnostic only: preserve multiplicity for audit; a qualifying click still
-- contributes at most one reward per item under ADR-001.
with
    offer_item_mapping as (
        select distinct offer_id, item_id
        from {{ ref("int_applicative__offer_item_id") }}
        where offer_id is not null and item_id is not null
    ),

    mapped_consult_offers as (
        select native_event.reco_call_id, item_mapping.item_id
        from {{ ref("int_firebase__native_event") }} as native_event
        inner join
            offer_item_mapping as item_mapping
            on native_event.offer_id = item_mapping.offer_id
        where
            native_event.event_name = "ConsultOffer"
            and native_event.reco_call_id is not null
            and item_mapping.item_id is not null
            and native_event.event_date >= date_sub(current_date(), interval 60 day)
    )

select reco_call_id, item_id, count(*) as consult_offer_rows
from mapped_consult_offers
group by reco_call_id, item_id
having count(*) > 1
