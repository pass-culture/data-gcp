---
title: Collective booking metrics
description: Key indicators from the `metrics_cultural_partner__booking_collective` model.
---

{% docs description__metrics_cultural_partner__booking_collective %}

The `metrics_cultural_partner__booking_collective` model provides collective booking indicators by month, school year and
**venue** geography (pre-reservations, confirmed bookings, confirmations, actions; monthly and school year to date).
It is the central model for collective booking indicators by cultural partner location, for export, monitoring
and governance. See [`int_kpi__cultural_partner_booking_collective`](#!/model/model.data_gcp_dbt.int_kpi__cultural_partner_booking_collective) for the rules.

{% enddocs %}

## Table Description

Each row represents the key indicators related to collective bookings, calculated for a specific month, school year and venue geographic level (department / region / city / EPCI).

{% docs table__metrics_cultural_partner__booking_collective %}{% enddocs %}
