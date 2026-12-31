-- Evidence test only: any returned rows represent item-mapping gaps for
-- ConsultOffer events that carry the recommendation call ID.
select native_event.offer_id
from {{ ref("int_firebase__native_event") }} as native_event
left join
    {{ ref("int_applicative__offer_item_id") }} as item_mapping
    on native_event.offer_id = item_mapping.offer_id
where
    native_event.event_name = "ConsultOffer"
    and native_event.reco_call_id is not null
    and native_event.offer_id is not null
    and native_event.event_date >= date_sub(current_date(), interval 60 day)
    and item_mapping.item_id is null
