-- Idempotent bootstrap of the tables read back by the linkage queries.
-- item_offer_mapping is read by the next run (candidates pool, carry-over), so
-- it must exist with its link_method / linked_at columns before the first run
-- that writes them.
create table if not exists `{{ params.ml_linkage_dataset }}.item_offer_mapping` (
    item_id string, offer_id string, link_method string, linked_at date
)
;

alter table `{{ params.ml_linkage_dataset }}.item_offer_mapping`
add column if not exists link_method string,
add column if not exists linked_at date
;
