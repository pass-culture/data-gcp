-- The existing mapping is tested for unique offer/item pairs, not one item per
-- offer. Surface many-to-many mappings rather than multiplying ConsultOffer
-- evidence silently.
select offer_id
from {{ ref("int_applicative__offer_item_id") }}
group by offer_id
having count(distinct item_id) > 1
