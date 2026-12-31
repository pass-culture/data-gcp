-- Evidence test only: this quantifies ConsultOffer events with a recommendation
-- call ID but no matching sink item at the same (reco_call_id, item_id) key.
with
    mapped_consult_offers as (
        select distinct native_event.reco_call_id, item_mapping.item_id
        from {{ ref("int_firebase__native_event") }} as native_event
        inner join
            {{ ref("int_applicative__offer_item_id") }} as item_mapping
            on native_event.offer_id = item_mapping.offer_id
        where
            native_event.event_name = "ConsultOffer"
            and native_event.reco_call_id is not null
            and item_mapping.item_id is not null
            and native_event.event_date >= date_sub(current_date(), interval 60 day)
    )

select consult.reco_call_id, consult.item_id
from mapped_consult_offers as consult
left join
    {{ ref("int_pcreco__past_offer_context_sink") }} as decision
    on consult.reco_call_id = decision.reco_call_id
    and consult.item_id = decision.item_id
where decision.reco_call_id is null
