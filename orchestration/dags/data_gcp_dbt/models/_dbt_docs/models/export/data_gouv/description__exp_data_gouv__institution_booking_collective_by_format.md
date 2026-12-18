---
title: "Collective bookings by offer format (data.gouv.fr)"
description: Description of the `exp_data_gouv__institution_booking_collective_by_format` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__institution_booking_collective_by_format %}

# Table: Collective bookings by offer format (data.gouv.fr)

The `exp_data_gouv__institution_booking_collective_by_format` table gives the confirmed collective bookings by offer format and department of the school.

{% enddocs %}

## Table description

Resource `institution_booking_collective_by_format` of data.gouv.fr, read from [exp_base__institution_booking_collective_by_format](../export_base/description__exp_base__institution_booking_collective_by_format.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. A booking counts in each format of its offer: never sum over formats.

**Grain**: `partition_month`, `collective_offer_format`, `department_name`.

KPI definition: [Collective bookings by format](../../../kpis/collective/eac_bookings_by_format.md).

{% docs table__exp_data_gouv__institution_booking_collective_by_format %}{% enddocs %}
