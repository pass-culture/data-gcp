---
title: User Address Geocode
description: Description of the `int_api_gouv__user_address_geocode` table.
---

{% docs description__int_api_gouv__user_address_geocode %}

One successful geocode per user and address string, from the geocoding job output (`raw.user_address`).
It is the single geocoding table every user location reads: the current address (`int_api_gouv__user_address`) and each version of the address history (`int_history__user_beneficiary_information_history`).
Every address version is queued once by `int_api_gouv__user_address_candidate_queue`, so an address change is geocoded on its own.

{% enddocs %}
