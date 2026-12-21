select
    {{ normalize_gtl_id("gtl_id") }} as gtl_id,
    upper(gtl_type) as gtl_type,
    gtl_label_level_1,
    gtl_label_level_2,
    gtl_label_level_3,
    gtl_label_level_4
from {{ source("raw_eu9", "applicative_database_titelive_gtl") }}
