select territory_code, count(*) as total_quarters
from {{ ref("exp_observatory__diversity_amount") }}
group by territory_code
having count(*) != 9
