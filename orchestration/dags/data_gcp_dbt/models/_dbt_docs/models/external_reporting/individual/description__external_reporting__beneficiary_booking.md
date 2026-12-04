---
title: Beneficiary Booking Indicators
description: Key indicators from the `external_reporting__beneficiary_booking` model.
---

{% docs description__external_reporting__beneficiary_booking %}

The `external_reporting__beneficiary_booking` model provides the used bookings and amounts spent by the beneficiaries living in each territory (user geography), wherever they booked.
Monthly flows by month of use, part of `external_reporting__individual`. France, regions and departments are sums of the cells of [`exp_base__beneficiary_booking`](#!/model/model.data_gcp_dbt.exp_base__beneficiary_booking) (masked cells left out), so that they match the vidoc export; EPCI and municipalities are rolled up from [`metrics_beneficiary__booking`](#!/model/model.data_gcp_dbt.metrics_beneficiary__booking).

{% enddocs %}

## Table Description

Each row represents a key indicator calculated for a specific month and geographic aggregation level.

{% docs table__external_reporting__beneficiary_booking %}{% enddocs %}
