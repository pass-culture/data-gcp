{#
    Addresses to geocode: every address version a user ever declared (profile
    completion or profile modification, from the beneficiary information history)
    and the current address of every user, that was never sent to the geocoding
    job. A string is sent once per user, whatever the result: an address change
    makes a new string, hence a new geocode.
#}
with
    -- every address version of the history (profile completion and modification)
    history_address as (
        select
            user_id,
            user_full_address,
            timestamp(user_information_created_at) as address_declared_at
        from {{ ref("int_history__user_beneficiary_information_history_base") }}
        where coalesce(user_address, '') <> '' and user_postal_code is not null
    ),

    -- current address of every user, beneficiary or not
    current_address as (
        select
            user_id,
            timestamp(user_creation_date) as address_declared_at,
            {{ user_full_address("user_address", "user_postal_code", "user_city") }}
            as user_full_address
        from {{ source("raw_eu9", "applicative_database_user") }}
        where coalesce(user_address, '') <> '' and user_postal_code is not null
    ),

    all_address as (
        select user_id, address_declared_at, user_full_address
        from history_address
        union all
        select user_id, address_declared_at, user_full_address
        from current_address
    ),

    candidate as (
        select
            user_id, user_full_address, max(address_declared_at) as address_declared_at
        from all_address
        group by user_id, user_full_address
    ),

    -- every string already sent, successful or not
    already_sent as (
        -- quotes stripped: older strings were built with json_extract
        select distinct
            user_id, replace(user_full_address, '"', '') as user_full_address
        from {{ source("raw_eu9", "user_address") }}
    )

select
    candidate.user_id,
    candidate.user_full_address,
    candidate.address_declared_at as user_address_last_calculation_at,
    u.user_creation_date as user_creation_at
from candidate
inner join
    {{ source("raw_eu9", "applicative_database_user") }} as u
    on candidate.user_id = u.user_id
left join
    already_sent
    on candidate.user_id = already_sent.user_id
    and candidate.user_full_address = already_sent.user_full_address
where already_sent.user_id is null
