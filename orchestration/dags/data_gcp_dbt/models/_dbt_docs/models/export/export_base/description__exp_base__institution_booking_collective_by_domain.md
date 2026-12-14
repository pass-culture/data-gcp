---
title: Collective bookings by domain and school territory (export base)
description: Description of the `exp_base__institution_booking_collective_by_domain` table, the export base of `exp_vidoc__institution_booking_collective_by_domain`.
---

{% docs description__exp_base__institution_booking_collective_by_domain %}

# Table: Collective bookings by domain and school territory (export base)

The `exp_base__institution_booking_collective_by_domain` table holds the collective (EAC) bookings by educational domain, month, scholar year and **school** territory. An offer with several domains counts in each: domains are not summable. It is the single source of these figures for every export.

{% enddocs %}

## Table description

- **No statistical secret**: school counts and public credit, not data about people or businesses, as in external reporting.
- **Read by** [exp_vidoc__institution_booking_collective_by_domain](../vidoc/description__exp_vidoc_institution_booking_collective_by_domain.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc__institution_booking_collective_by_domain](../vidoc/description__exp_vidoc_institution_booking_collective_by_domain.md).

{% docs table__exp_base__institution_booking_collective_by_domain %}{% enddocs %}
