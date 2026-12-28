{{ config(**custom_table_config(cluster_by=["ip_bucket"])) }}

-- GeoLite2 ASN and country merged on IPv4: the ranges of both files are cut at every
-- boundary, so each IPv4 address falls in exactly one range. A range is repeated once
-- per
-- /16 block it covers (ip_bucket), so a lookup stays a cheap equi-join:
-- ip_bucket = div(ip_int, 65536) and ip_int between ip_range_start_int and
-- ip_range_end_int
-- with ip_int = net.ipv4_to_int64(net.safe_ip_from_string(ip)).
with
    asn as (
        select
            network_start_int,
            network_end_int,
            autonomous_system_number,
            autonomous_system_organization
        from {{ source("seed", "geolite2_asn") }}
        where ip_version = 4
    ),

    country as (
        select
            network_start_int,
            network_end_int,
            continent_code,
            country_iso_code,
            registered_country_iso_code,
            is_anycast
        from {{ source("seed", "geolite2_country") }}
        where ip_version = 4
    ),

    boundaries as (
        select network_start_int as boundary
        from asn
        union distinct
        select network_end_int + 1 as boundary
        from asn
        union distinct
        select network_start_int
        from country
        union distinct
        select network_end_int + 1 as boundary
        from country
    ),

    ranges as (
        select
            boundary as ip_range_start_int,
            lead(boundary) over (order by boundary) - 1 as ip_range_end_int
        from boundaries
    ),

    asn_bucket as (
        select asn.*, ip_bucket
        from
            asn,
            unnest(
                generate_array(
                    div(network_start_int, 65536), div(network_end_int, 65536)
                )
            ) as ip_bucket
    ),

    country_bucket as (
        select country.*, ip_bucket
        from
            country,
            unnest(
                generate_array(
                    div(network_start_int, 65536), div(network_end_int, 65536)
                )
            ) as ip_bucket
    ),

    ranges_bucket as (
        select ranges.*, ip_bucket
        from
            ranges,
            unnest(
                generate_array(
                    div(ip_range_start_int, 65536), div(ip_range_end_int, 65536)
                )
            ) as ip_bucket
        where ip_range_end_int is not null
    )

select
    ranges_bucket.ip_bucket,
    ranges_bucket.ip_range_start_int,
    ranges_bucket.ip_range_end_int,
    asn_bucket.autonomous_system_number,
    asn_bucket.autonomous_system_organization,
    country_bucket.continent_code,
    country_bucket.country_iso_code,
    country_bucket.registered_country_iso_code,
    coalesce(
        country_bucket.country_iso_code, country_bucket.registered_country_iso_code
    ) as country_code,
    country_bucket.is_anycast = 1 as is_anycast
from ranges_bucket
left join
    asn_bucket
    on ranges_bucket.ip_bucket = asn_bucket.ip_bucket
    and ranges_bucket.ip_range_start_int
    between asn_bucket.network_start_int and asn_bucket.network_end_int
left join
    country_bucket
    on ranges_bucket.ip_bucket = country_bucket.ip_bucket
    and ranges_bucket.ip_range_start_int
    between country_bucket.network_start_int and country_bucket.network_end_int
where
    asn_bucket.autonomous_system_number is not null
    or coalesce(
        country_bucket.country_iso_code, country_bucket.registered_country_iso_code
    )
    is not null
