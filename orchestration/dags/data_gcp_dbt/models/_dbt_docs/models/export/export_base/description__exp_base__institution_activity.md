---
title: "Schools: activity and credit (export base)"
description: Description of the `exp_base__institution_activity` table, the export base of `exp_vidoc__institution_activity`.
---

{% docs description__exp_base__institution_activity %}

# Table: Schools: activity and credit (export base)

The `exp_base__institution_activity` table holds by month, scholar year and school department, the institutions open to the collective part, the institutions engaged, the credit granted and the credit spent and reimbursed. It is the single source of these figures for every export.

{% enddocs %}

## Table description

- **No statistical secret**: school counts and public credit, not data about people or businesses, as in external reporting.
- **Read by** [exp_vidoc__institution_activity](../vidoc/description__exp_vidoc_institution__activity.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc__institution_activity](../vidoc/description__exp_vidoc_institution__activity.md).

{% docs table__exp_base__institution_activity %}{% enddocs %}
