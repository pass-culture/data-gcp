---
title: "Collective bookings by territory of the venue (data.gouv.fr)"
description: Description of the `exp_data_gouv__cultural_partner_booking_collective` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__cultural_partner_booking_collective %}

# Table: Collective bookings by territory of the venue (data.gouv.fr)

The `exp_data_gouv__cultural_partner_booking_collective` table gives the confirmed collective bookings received by the cultural partners and their amounts, by territory of the venue.

{% enddocs %}

## Table description

Resource `cultural_partner_booking_collective` of data.gouv.fr, read from [exp_base__cultural_partner_booking_collective](../export_base/description__exp_base__cultural_partner_booking_collective.md). One row per territory of each level (`DEP`, `REG`, `NAT`; the `GROUP` rows stay in the base): read a level from its own rows, never sum departments, as masked territories would be missing. A secret territory has empty figures on every month. Closed months only, from January 2022.

**Grain**: `partition_month`, `territory_level`, `territory_code`.

KPI definition: [Collective bookings](../../../kpis/collective/eac_collective_bookings.md).

{% docs table__exp_data_gouv__cultural_partner_booking_collective %}{% enddocs %}
