select *  -- noqa: AM04
from {{ source("raw", "applicative_database_finance_incident") }}
