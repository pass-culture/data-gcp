---
title: "Collective bookings by educational domain (data.gouv.fr)"
description: Description of the `exp_data_gouv__institution_booking_collective_by_domain` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__institution_booking_collective_by_domain %}

# Table: Collective bookings by educational domain (data.gouv.fr)

The `exp_data_gouv__institution_booking_collective_by_domain` table gives the confirmed collective bookings by educational domain and department of the school.

{% enddocs %}

## Table description

Resource `institution_booking_collective_by_domain` of data.gouv.fr, read from [exp_base__institution_booking_collective_by_domain](../export_base/description__exp_base__institution_booking_collective_by_domain.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. A booking counts in each domain of its offer: never sum over domains.

**Grain**: `partition_month`, `educational_domain_name`, `department_name`.

KPI definition: [Collective bookings by domain](../../../kpis/collective/eac_bookings_by_domain.md).

{% docs table__exp_data_gouv__institution_booking_collective_by_domain %}{% enddocs %}
