---
title: "Active and activated cultural partners (data.gouv.fr)"
description: Description of the `exp_data_gouv__cultural_partner_activity` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__cultural_partner_activity %}

# Table: Active and activated cultural partners (data.gouv.fr)

The `exp_data_gouv__cultural_partner_activity` table counts the active cultural partners by channel and the partners ever activated, by department of the venue.

{% enddocs %}

## Table description

Resource `cultural_partner_activity` of data.gouv.fr, read from [exp_base__cultural_partner_activity](../export_base/description__exp_base__cultural_partner_activity.md). Summed to the department, from June 2023: the first month with a full 365-day window.

**Grain**: `partition_month`, `department_name`.

KPI definition: [Active cultural partners](../../../kpis/partners/active_cultural_partners.md), [Activated cultural partners](../../../kpis/partners/activated_cultural_partners.md).

{% docs table__exp_data_gouv__cultural_partner_activity %}{% enddocs %}
