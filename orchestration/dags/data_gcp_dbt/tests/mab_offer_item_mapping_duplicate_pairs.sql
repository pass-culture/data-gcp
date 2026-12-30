-- Evidence test only: duplicate mapping rows would otherwise multiply
-- ConsultOffer evidence counts during the offer-to-item join.
select offer_id, item_id
from {{ ref("int_applicative__offer_item_id") }}
group by offer_id, item_id
having count(*) > 1
