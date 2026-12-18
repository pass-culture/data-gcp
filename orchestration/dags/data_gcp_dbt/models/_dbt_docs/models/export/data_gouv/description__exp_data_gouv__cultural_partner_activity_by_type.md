---
title: "Cultural partners by type (data.gouv.fr)"
description: Description of the `exp_data_gouv__cultural_partner_activity_by_type` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__cultural_partner_activity_by_type %}

# Table: Cultural partners by type (data.gouv.fr)

The `exp_data_gouv__cultural_partner_activity_by_type` table counts the active and the ever activated cultural partners by partner type, by department of the venue.

{% enddocs %}

## Table description

Resource `cultural_partner_activity_by_type` of data.gouv.fr, read from [exp_base__cultural_partner_activity_by_type](../export_base/description__exp_base__cultural_partner_activity_by_type.md). Same months as [exp_data_gouv__cultural_partner_activity](description__exp_data_gouv__cultural_partner_activity.md). A partner can have several types and the `tag_*` rows are labels: never sum over `partner_type`.

**Grain**: `partition_month`, `partner_type`, `department_name`.

KPI definition: [Cultural partners by type](../../../kpis/partners/active_cultural_partners_by_type.md).

{% docs table__exp_data_gouv__cultural_partner_activity_by_type %}{% enddocs %}
