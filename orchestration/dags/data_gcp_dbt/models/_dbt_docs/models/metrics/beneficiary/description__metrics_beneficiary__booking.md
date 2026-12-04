---
title: Individual booking metrics
description: Key indicators from the `metrics_beneficiary__booking` model.
---

{% docs description__metrics_beneficiary__booking %}

The `metrics_beneficiary__booking` model provides individual booking indicators by month, **beneficiary**
geography, **venue** geography and offer category: used bookings and amounts by month of use, all and free
bookings (cancelled included) by month of creation. It is the central model for individual booking indicators,
for export, monitoring and governance. See
[`int_kpi__beneficiary_booking`](#!/model/model.data_gcp_dbt.int_kpi__beneficiary_booking) for the rules.

{% enddocs %}

## Table Description

Each row represents the individual booking flows of a month for a beneficiary municipality, a venue municipality
and an offer category.

{% docs table__metrics_beneficiary__booking %}{% enddocs %}
