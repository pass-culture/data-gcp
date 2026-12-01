---
title: Collective bookings by format and school territory (export base)
description: Description of the `exp_base__institution_booking_collective_by_format` table, the export base of `exp_vidoc__institution_booking_collective_by_format`.
---

{% docs description__exp_base__institution_booking_collective_by_format %}

# Table: Collective bookings by format and school territory (export base)

The `exp_base__institution_booking_collective_by_format` table holds the collective (EAC) bookings by offer format, month, scholar year and **school** territory. An offer with several formats counts in each: formats are not summable. It is the single source of these figures for every export.

{% enddocs %}

## Table description

- **No statistical secret**: school counts and public credit, not data about people or businesses, as in external reporting.
- **Read by** [exp_vidoc__institution_booking_collective_by_format](../vidoc/description__exp_vidoc_institution_booking_collective_by_format.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc__institution_booking_collective_by_format](../vidoc/description__exp_vidoc_institution_booking_collective_by_format.md).

{% docs table__exp_base__institution_booking_collective_by_format %}{% enddocs %}
