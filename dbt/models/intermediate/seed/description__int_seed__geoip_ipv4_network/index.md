The `int_seed__geoip_ipv4_network` table merges the MaxMind GeoLite2 ASN and Country IPv4 networks (seeds `geolite2_asn` and `geolite2_country`): both files are cut at every boundary, so each IPv4 address falls in exactly one range, with its autonomous system (network operator) and country. A range is repeated once per /16 block it covers (`ip_bucket`), so a lookup is an equi-join: `ip_bucket = div(ip_int, 65536) and ip_int between ip_range_start_int and ip_range_end_int`, with `ip_int = net.ipv4_to_int64(net.safe_ip_from_string(ip))`. GeoLite2 has no network type: telling a hosting or VPN provider from an internet service provider is left to the `autonomous_system_organization`.

## Table description

| name                           | data_type | description                                                                                                                        |
| ------------------------------ | --------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| ip_bucket                      | INT64     | /16 block of the range (integer value of the address divided by 65536); a range spanning several blocks has one row per block.     |
| ip_range_start_int             | INT64     | First IPv4 address of the range, as an integer.                                                                                    |
| ip_range_end_int               | INT64     | Last IPv4 address of the range, as an integer.                                                                                     |
| autonomous_system_number       | INT64     | Autonomous system number (ASN) announcing the range, from GeoLite2 ASN.                                                            |
| autonomous_system_organization | STRING    | Organization operating the autonomous system (internet service provider, mobile operator, hosting provider...), from GeoLite2 ASN. |
| continent_code                 | STRING    | Continent code of the range, from GeoLite2 Country.                                                                                |
| country_code                   | STRING    | ISO country code of the range: the geolocated country, else the registered country.                                                |
| country_iso_code               | STRING    | ISO country code where the range is geolocated, from GeoLite2 Country.                                                             |
| registered_country_iso_code    | STRING    | ISO country code where the range is registered, from GeoLite2 Country.                                                             |
| is_anycast                     | BOOLEAN   | Whether the range is announced from several locations (anycast), from GeoLite2 Country.                                            |
