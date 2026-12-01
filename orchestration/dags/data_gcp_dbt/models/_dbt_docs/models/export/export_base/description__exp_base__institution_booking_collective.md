---
title: Collective bookings by school territory (export base)
description: Description of the `exp_base__institution_booking_collective` table, the export base of `exp_vidoc__institution_booking_collective`.
---

{% docs description__exp_base__institution_booking_collective %}

# Table: Collective bookings by school territory (export base)

The `exp_base__institution_booking_collective` table holds the confirmed collective (EAC) bookings and their amount by month, scholar year and **school** territory. It is the single source of these figures for every export.

{% enddocs %}

## Table description

- **No statistical secret**: school counts and public credit, not data about people or businesses, as in external reporting.
- **Read by** [exp_vidoc__institution_booking_collective](../vidoc/description__exp_vidoc_institution_booking_collective.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc__institution_booking_collective](../vidoc/description__exp_vidoc_institution_booking_collective.md).

{% docs table__exp_base__institution_booking_collective %}{% enddocs %}
