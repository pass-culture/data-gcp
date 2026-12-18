-- each coverage series has its 24 months
select territory_code, milestone_age, count(*) as total_months
from {{ ref("exp_observatory__beneficiary_coverage") }}
group by territory_code, milestone_age
having count(*) != 24
