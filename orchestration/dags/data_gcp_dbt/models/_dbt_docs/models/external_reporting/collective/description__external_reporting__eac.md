---
title: Individual Indicators
description: Key indicators from the `external_reporting__eac` model.
---

{% docs description__external_reporting__eac %}

The `external_reporting__eac` model provides aggregated key indicators related to pass Culture government priority politic for the collective part.
It is designed for automated export, especially in Excel format.

Collective offer and booking KPIs (`external_reporting__eac_offer_booking`) are a roll-up of the `metrics_cultural_partner__offer_collective_created*`
and `metrics_cultural_partner__booking_collective*` models. KPIs without suffix follow the venue (cultural partner) geography; KPIs
containing `_etablissements` follow the school geography. Use `aggregation` to combine months: sum `flow` KPIs, take
the last month of `stock` KPIs.

`total_offres_reservables_recues_etablissements` and `total_confirmations_collectives_etablissements` are also split
by the density of the school's municipality (`_urbain` and `_rural` suffixes). Schools with an unknown density are in
neither split, so the two splits may not add up to the total.

Domain, format, school (EPLE) participation, student coverage and credit usage KPIs (`external_reporting__eac_domain`,
`_format`, `_institution`, `_coverage`, `_credit_usage`) are roll-ups of `metrics_institution__booking_collective_by_domain`,
`metrics_institution__booking_collective_by_format`, `metrics_institution__activity`, `metrics_student__coverage` and
`metrics_institution__booking_collective`, all on the school geography.

{% enddocs %}

## Table Description

Each row represents a key indicator calculated for a specific month and geographic aggregation level.
A lexique details the meaning of each kpi_name here: https://docs.google.com/spreadsheets/d/13Epof9MJbtN7srmDIld3-7QN0Hq6WpX7/edit?usp=sharing&ouid=113033507472186952579&rtpof=true&sd=true

{% docs table__external_reporting__eac %}{% enddocs %}
