select
    event_date,
    reco_call_id,
    user_id,
    item_id,
    offer_id,
    rank_position,
    model_version,
    context,
    item_displayed_timestamp,
    view_item,
    consult_offer_timestamp,
    consult_offer,
    diversification_score,
    case
        when item_displayed_timestamp is null
        then cast(null as float64)
        when consult_offer
        then
            cast({{ var("w_click", 1) }} as float64)
            + cast({{ var("w_div", 1) }} as float64) * diversification_score
        when
            current_timestamp()
            >= timestamp_add(item_displayed_timestamp, interval 24 hour)
        then cast(0 as float64)
        else cast(null as float64)
    end as reward
from {{ ref("int_pcreco__mab_item_observation") }}
