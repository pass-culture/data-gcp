# GeoIP IPv4 network Fields Documentation

{% docs column__ip_bucket %}
/16 block of the range (integer value of the address divided by 65536); a range spanning several blocks has one row per block.
{% enddocs %}

{% docs column__ip_range_start_int %}
First IPv4 address of the range, as an integer.
{% enddocs %}

{% docs column__ip_range_end_int %}
Last IPv4 address of the range, as an integer.
{% enddocs %}

{% docs column__autonomous_system_number %}
Autonomous system number (ASN) announcing the range, from GeoLite2 ASN.
{% enddocs %}

{% docs column__autonomous_system_organization %}
Organization operating the autonomous system (internet service provider, mobile operator, hosting provider...), from GeoLite2 ASN.
{% enddocs %}

{% docs column__continent_code %}
Continent code of the range, from GeoLite2 Country.
{% enddocs %}

{% docs column__country_code %}
ISO country code of the range: the geolocated country, else the registered country.
{% enddocs %}

{% docs column__country_iso_code %}
ISO country code where the range is geolocated, from GeoLite2 Country.
{% enddocs %}

{% docs column__registered_country_iso_code %}
ISO country code where the range is registered, from GeoLite2 Country.
{% enddocs %}

{% docs column__is_anycast %}
Whether the range is announced from several locations (anycast), from GeoLite2 Country.
{% enddocs %}
