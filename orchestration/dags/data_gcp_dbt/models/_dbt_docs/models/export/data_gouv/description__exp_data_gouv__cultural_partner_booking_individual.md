---
title: "Individual bookings and revenue by territory of the venue (data.gouv.fr)"
description: Description of the `exp_data_gouv__cultural_partner_booking_individual` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__cultural_partner_booking_individual %}

# Table: Individual bookings and revenue by territory of the venue (data.gouv.fr)

The `exp_data_gouv__cultural_partner_booking_individual` table gives the used individual bookings received by the cultural partners and their revenue, by territory of the venue.

{% enddocs %}

## Table description

Resource `cultural_partner_booking_individual` of data.gouv.fr, read from [exp_base__cultural_partner_booking_individual](../export_base/description__exp_base__cultural_partner_booking_individual.md). One row per territory of each level (`DEP`, `REG`, `NAT`; the `GROUP` rows stay in the base): read a level from its own rows, never sum departments, as masked territories would be missing. A secret territory has empty figures on every month. Closed months only, from January 2022. The reimbursed and contributed amounts stay in the base.

**Grain**: `partition_month`, `territory_level`, `territory_code`.

KPI definition: [Bookings by venue territory](../../../kpis/partners/individual_bookings_venue_territory.md), [Revenue by venue territory](../../../kpis/partners/individual_revenue_venue_territory.md).

{% docs table__exp_data_gouv__cultural_partner_booking_individual %}{% enddocs %}
