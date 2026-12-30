-- Evidence test only: this quantifies Firebase ViewItem pairs with a
-- recommendation call ID but no matching sink item at the same key.
with
    view_item_pairs as (
        select distinct reco_call_id, viewed_item_id as item_id
        from {{ ref("int_firebase__native_daily_item_viewed") }}
        where
            reco_call_id is not null
            and viewed_item_id is not null
            and event_date >= date_sub(current_date(), interval 60 day)
    )

select view_item.reco_call_id, view_item.item_id
from view_item_pairs as view_item
left join
    {{ ref("int_pcreco__past_offer_context_sink") }} as decision
    on view_item.reco_call_id = decision.reco_call_id
    and view_item.item_id = decision.item_id
where decision.reco_call_id is null
