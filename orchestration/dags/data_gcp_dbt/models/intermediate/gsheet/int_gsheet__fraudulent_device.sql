select
    trim(fraudulent_device_id) as fraudulent_device_id,
    safe.parse_date(
        '%d/%m/%Y', trim(fraudulent_device_tagged_date)
    ) as fraudulent_device_tagged_date,
    nullif(trim(fraudulent_device_reason), '') as fraudulent_device_reason,
    nullif(trim(fraudulent_device_comment), '') as fraudulent_device_comment,
    nullif(trim(fraudulent_device_source), '') as fraudulent_device_source,
    -- A listed device is suspected by default, until the Fraud team gives a reason.
    case
        when nullif(trim(fraudulent_device_reason), '') is null
        then 'suspected'
        when trim(fraudulent_device_reason) = 'Pas de fraude'
        then 'cleared'
        else 'confirmed'
    end as fraudulent_device_status
from {{ source("raw_eu9", "gsheet_fraudulent_device") }}
where nullif(trim(fraudulent_device_id), '') is not null
