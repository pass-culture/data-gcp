select * from {{ source("raw_eu9", "applicative_database_invoice_cashflow") }}
