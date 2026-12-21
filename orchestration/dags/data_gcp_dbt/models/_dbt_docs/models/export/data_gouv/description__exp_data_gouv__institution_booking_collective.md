---
title: "Collective bookings by school territory (data.gouv.fr)"
description: Description of the `exp_data_gouv__institution_booking_collective` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__institution_booking_collective %}

# Table: Collective bookings by school territory (data.gouv.fr)

The `exp_data_gouv__institution_booking_collective` table gives the confirmed collective bookings and their amounts, by department of the school.

{% enddocs %}

## Table description

Resource `institution_booking_collective` of data.gouv.fr, read from [exp_base__institution_booking_collective](../export_base/description__exp_base__institution_booking_collective.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`.

**Grain**: `partition_month`, `department_name`.

KPI definition: [Collective bookings](../../../kpis/collective/eac_collective_bookings.md).

{% docs table__exp_data_gouv__institution_booking_collective %}{% enddocs %}
