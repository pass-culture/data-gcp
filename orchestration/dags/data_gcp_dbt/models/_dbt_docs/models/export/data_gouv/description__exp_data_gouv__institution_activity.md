---
title: "Schools: engagement and credit (data.gouv.fr)"
description: Description of the `exp_data_gouv__institution_activity` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__institution_activity %}

# Table: Schools: engagement and credit (data.gouv.fr)

The `exp_data_gouv__institution_activity` table gives the schools credited, those that booked, the credit granted and the credit spent since the start of the school year, by department of the school.

{% enddocs %}

## Table description

Resource `institution_activity` of data.gouv.fr, read from [exp_base__institution_activity](../export_base/description__exp_base__institution_activity.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. Every figure is cumulative since September: never sum over months.

**Grain**: `partition_month`, `department_name`.

KPI definition: [School participation](../../../kpis/collective/institution_eac_participation_rate.md), [Credit consumption](../../../kpis/collective/eac_credit_consumption_rate.md).

{% docs table__exp_data_gouv__institution_activity %}{% enddocs %}
