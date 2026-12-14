---
title: Bookable collective offers by venue territory (export base)
description: Description of the `exp_base__cultural_partner_offer_collective` table, the export base of `exp_vidoc__cultural_partner_offer_collective`.
---

{% docs description__exp_base__cultural_partner_offer_collective %}

# Table: Bookable collective offers by venue territory (export base)

The `exp_base__cultural_partner_offer_collective` table holds the bookable (non template) collective offers created and pre-booked, and the partners with a first bookable offer, by month, scholar year and **venue** territory. It is the single source of these figures for every export.

{% enddocs %}

## Table description

- **No statistical secret**: offer and partner counts, not revenue, as in external reporting.
- **Read by** [exp_vidoc__cultural_partner_offer_collective](../vidoc/description__exp_vidoc_cultural_partner_offer_collective.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc__cultural_partner_offer_collective](../vidoc/description__exp_vidoc_cultural_partner_offer_collective.md).

{% docs table__exp_base__cultural_partner_offer_collective %}{% enddocs %}
