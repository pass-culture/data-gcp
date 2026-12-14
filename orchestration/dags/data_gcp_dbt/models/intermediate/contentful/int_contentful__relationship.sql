select parent, child, execution_date
from {{ source("raw_eu9", "contentful_relationship") }}
qualify row_number() over (partition by parent, child order by execution_date desc) = 1
