select distinct ux_name, backend_name, nullif(gtl_label, '') as gtl_label
from {{ source("seed", "qpi_gtl_mapping") }}
