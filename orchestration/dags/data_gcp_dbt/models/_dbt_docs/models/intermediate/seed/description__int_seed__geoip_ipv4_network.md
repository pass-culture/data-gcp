---
title: GeoIP IPv4 network
description: Description of the `int_seed__geoip_ipv4_network` table.
---

{% docs description__int_seed__geoip_ipv4_network %}

The `int_seed__geoip_ipv4_network` table merges the MaxMind GeoLite2 ASN and Country IPv4 networks (seeds `geolite2_asn` and `geolite2_country`): both files are cut at every boundary, so each IPv4 address falls in exactly one range, with its autonomous system (network operator) and country.
A range is repeated once per /16 block it covers (`ip_bucket`), so a lookup is an equi-join: `ip_bucket = div(ip_int, 65536) and ip_int between ip_range_start_int and ip_range_end_int`, with `ip_int = net.ipv4_to_int64(net.safe_ip_from_string(ip))`.
GeoLite2 has no network type: telling a hosting or VPN provider from an internet service provider is left to the `autonomous_system_organization`.

{% enddocs %}

## Table description

{% docs table__int_seed__geoip_ipv4_network %}{% enddocs %}
