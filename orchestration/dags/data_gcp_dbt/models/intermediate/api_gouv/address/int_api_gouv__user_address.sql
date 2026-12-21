{{ config(**custom_table_config()) }}

{#
    Location of each user's CURRENT address. The geocode is the one of the current
    address string (int_api_gouv__user_address_geocode), so an address change made
    from the profile is located again once the geocoding job has run. Until then,
    an earlier geocode is used only when it lies in the current postal code;
    otherwise the postal code centroid.
#}
with
    current_address as (
        select
            adu.user_id,
            adu.user_department_code,
            adu.user_postal_code,
            timestamp(adu.user_creation_date) as user_creation_at,
            {{
                user_full_address(
                    "adu.user_address", "adu.user_postal_code", "adu.user_city"
                )
            }} as user_full_address
        from {{ source("raw_eu9", "applicative_database_user") }} as adu
        qualify
            row_number() over (
                partition by adu.user_id order by adu.user_creation_date desc
            )
            = 1
    ),

    -- latest earlier geocode in the same postal code, while the current string waits
    same_postal_code_geocode as (
        select
            ca.user_id,
            geocode.user_full_address,
            geocode.user_postal_code,
            geocode.geocode_type,
            geocode.user_longitude,
            geocode.user_latitude,
            geocode.user_address_geocode_updated_at
        from current_address as ca
        inner join
            {{ ref("int_api_gouv__user_address_geocode") }} as geocode
            on ca.user_id = geocode.user_id
            and ca.user_postal_code = geocode.user_postal_code
        qualify
            row_number() over (
                partition by ca.user_id
                order by geocode.user_address_geocode_updated_at desc
            )
            = 1
    ),

    address_combined as (
        select
            ca.user_id,
            ca.user_creation_at,
            ca.user_department_code,
            coalesce(
                eg.user_address_geocode_updated_at, sg.user_address_geocode_updated_at
            ) as user_address_geocode_updated_at,
            coalesce(eg.user_full_address, sg.user_full_address) as user_address_raw,
            coalesce(
                eg.geocode_type,
                sg.geocode_type,
                if(
                    pc.postal_approx_centroid_latitude is not null,
                    "postal_code",
                    "unknown"
                )
            ) as geocode_type,
            coalesce(
                eg.user_postal_code, sg.user_postal_code, ca.user_postal_code
            ) as user_postal_code,
            coalesce(
                eg.user_longitude,
                sg.user_longitude,
                pc.postal_approx_centroid_longitude
            ) as user_longitude,
            coalesce(
                eg.user_latitude, sg.user_latitude, pc.postal_approx_centroid_latitude
            ) as user_latitude
        from current_address as ca
        -- geocode of the current address string
        left join
            {{ ref("int_api_gouv__user_address_geocode") }} as eg
            on ca.user_id = eg.user_id
            and ca.user_full_address = eg.user_full_address
        left join same_postal_code_geocode as sg on ca.user_id = sg.user_id
        left join
            {{ ref("int_seed__geo_postal_code") }} as pc
            on ca.user_postal_code = pc.postal_code
    )

select
    user_id,
    user_creation_at,
    geocode_type,
    user_postal_code,
    user_longitude,
    user_latitude,
    user_address_geocode_updated_at,
    user_address_raw,
    coalesce(
        {{ postal_code_to_department_code("user_postal_code") }}, user_department_code
    ) as user_department_code
from address_combined
