select *
from {{ ref("int_pcreco__mab_item_observation") }}
where
    view_item_event_count
    != coalesce(array_length(item_displayed_timestamps), 0)
    + null_display_timestamp_count
    or consult_offer_event_count != coalesce(array_length(consult_offer_events), 0)
