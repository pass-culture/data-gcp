{{ config(**custom_table_config()) }}

{#
    One successful geocode per user and address string: the single geocoding table
    every user location reads, the current address (int_api_gouv__user_address) as
    well as each version of the address history
    (int_history__user_beneficiary_information_history). Keyed by
    (user_id, user_full_address), built with the user_full_address macro. Strings
    queued before this key existed were built with json_extract and kept the JSON
    quotes: they are stripped so those results still match.
#}
select
    user_id,
    replace(user_full_address, '"', '') as user_full_address,
    nullif(result_postcode, '') as user_postal_code,
    nullif(result_citycode, '') as user_city_code,
    nullif(result_city, '') as user_city,
    nullif(result_type, '') as geocode_type,
    safe_cast(nullif(longitude, '') as float64) as user_longitude,
    safe_cast(nullif(latitude, '') as float64) as user_latitude,
    timestamp(updated_at) as user_address_geocode_updated_at
from {{ source("raw_eu9", "user_address") }}
where result_status = 'ok' and user_id is not null
qualify
    row_number() over (
        partition by user_id, replace(user_full_address, '"', '')
        order by updated_at desc
    )
    = 1
