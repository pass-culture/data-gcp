select * from {{ source("raw_eu9", "applicative_database_finance_event") }}
