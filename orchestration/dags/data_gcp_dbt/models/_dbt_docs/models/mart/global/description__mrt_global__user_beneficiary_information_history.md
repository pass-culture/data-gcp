---
title: User Beneficiary Information History
description: Description of the `mrt_global__user_beneficiary_information_history` table.
---

{% docs description__mrt_global__user_beneficiary_information_history %}

# Table: User Beneficiary Information History

The `mrt_global__user_beneficiary_information_history` table tracks historical changes to user beneficiary information over time.

Built on `int_history__user_beneficiary_information_history`: one row per version of the declared profile (profile completion or profile modification), missing fields carried forward from the previous version. Each version is located from the geocode of its own address (`int_api_gouv__user_address_geocode`, the same geocoding table as the current address on the beneficiary tables), or from the postal code centroid while that address is waiting to be geocoded. The address declared at a given date is the last version created on or before that date.

{% enddocs %}

This table captures when users modify their profile information (activity status, address, city, postal code), allowing analysis of user behavior patterns while protecting privacy by excluding PII fields.

## Key Features

- Tracks activity changes (e.g., student to unemployed)
- Includes modification flags for each field type
- Maintains geographical aggregations (EPCI, IRIS, QPV) without exposing precise addresses
- Includes density and region information for demographic analysis
- Tracks user age at the time of information creation
- Supports temporal analysis with creation_timestamp and info_history_rank

## Privacy

This table excludes user_address, user_city, user_postal_code, and coordinates to protect PII.

## Table description

{% docs table__mrt_global__user_beneficiary_information_history %}{% enddocs %}
