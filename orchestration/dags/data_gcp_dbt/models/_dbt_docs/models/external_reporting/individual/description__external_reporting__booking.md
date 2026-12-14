---
title: Booking Indicators
description: Key indicators from the `external_reporting__booking` model.
---

{% docs description__external_reporting__booking %}

The `external_reporting__booking` model provides aggregated key indicators related to pass Culture bookings.
It is designed for automated export, especially in Excel format.
It rolls up [`metrics_beneficiary__booking`](#!/model/model.data_gcp_dbt.metrics_beneficiary__booking) and [`metrics_cultural_partner__offer_individual_free`](#!/model/model.data_gcp_dbt.metrics_cultural_partner__offer_individual_free) to the reporting dimensions.

{% enddocs %}

## Table Description

Each row represents a key indicator calculated for a specific month and geographic aggregation level.
A lexique details the meaning of each kpi_name here: https://docs.google.com/spreadsheets/d/13Epof9MJbtN7srmDIld3-7QN0Hq6WpX7/edit?usp=sharing&ouid=113033507472186952579&rtpof=true&sd=true

{% docs table__external_reporting__booking %}{% enddocs %}
