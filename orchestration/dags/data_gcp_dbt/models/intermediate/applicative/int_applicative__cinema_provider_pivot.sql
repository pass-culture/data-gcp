select * from {{ source("raw_eu9", "applicative_database_cinema_provider_pivot") }}
