---
title: User Monthly Address
description: Description of the `int_history__user_monthly_address` table.
---

{% docs description__int_history__user_monthly_address %}

Address of each beneficiary at the end of each month: the last address declared (profile completion or profile modification) on or before that month, from `int_history__user_beneficiary_information_history`.
One row per user and month, from the month of their first declared address.
The current month is rewritten on each run and past months are kept, so a rate by territory uses the address declared at its date.
The department comes from the declared postal code; IRIS, EPCI, QPV and density come from the geocode of that address version, or the postal code centroid while it is not geocoded yet.

{% enddocs %}
