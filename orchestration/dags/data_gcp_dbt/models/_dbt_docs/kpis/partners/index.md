---
title: "KPIs: Cultural partners"
description: "Active and activated cultural partners, and their bookings and revenue from individual bookings by venue territory."
---

## Cultural partners

Active and activated cultural partners, and their bookings and revenue from individual bookings by venue territory.

**Data protection**: Partner counts are out of scope of the statistical secret, which protects economic values of a business, not counts of establishments (lists of partners are public). Bookings and revenue by venue territory are under the **statistical secret** of external reporting: a secret department is hidden on every month. No category breakdown on the partner side: categories are read on the young people's side ([Usage](../usage/index.md)). See [Statistical confidentiality](../../references/statistical_confidentiality.md).

| KPI | Definition | VIDOC table(s) | data.gouv.fr | Observatory | Tracking |
|-----|-----------|-----------------|--------------|-------------|----------|
| [Number of active cultural partners by channel](active_cultural_partners.md) | Venues with a bookable offer in the last 365 days: individual only, collective only, both | `exp_vidoc_cultural_partner_activity` | `cultural_partner_activity` | `cultural_partner_activity` | Monthly (rolling 365 days) |
| [Cumulative number of activated cultural partners](activated_cultural_partners.md) | Venues that have created an offer that became bookable (since 2022-06-10) | `exp_vidoc_cultural_partner_activity` | `cultural_partner_activity` | `cultural_partner_activity` | Monthly (cumulative) |
| [Number of active and activated cultural partners by type](active_cultural_partners_by_type.md) | Active and activated venues for one partner type (never summed over types) | `exp_vidoc_cultural_partner_activity_by_type` | `cultural_partner_activity_by_type` | `cultural_partner_activity_by_type` | Monthly (rolling 365 days) |
| [Individual bookings and tickets by venue territory](individual_bookings_venue_territory.md) | Used individual bookings and tickets in a payment batch, by venue department | `exp_vidoc_cultural_partner_booking_individual` | `cultural_partner_booking_individual` | `cultural_partner_booking` | Monthly |
| [Individual booking revenue by venue territory](individual_revenue_venue_territory.md) | Partner revenue, reimbursed and contributed amounts, by venue department | `exp_vidoc_cultural_partner_booking_individual` | `cultural_partner_booking_individual` | `cultural_partner_booking` | Monthly |
