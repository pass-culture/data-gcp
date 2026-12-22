---
title: "Pupils who took part in a collective project (data.gouv.fr)"
description: Description of the `exp_data_gouv__student_coverage` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__student_coverage %}

# Table: Pupils who took part in a collective project (data.gouv.fr)

The `exp_data_gouv__student_coverage` table counts the pupils who took part in at least one collective project since the start of the school year, by department of the school.

{% enddocs %}

## Table description

Resource `student_coverage` of data.gouv.fr, read from [exp_base__student_coverage](../export_base/description__exp_base__student_coverage.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. Cumulative since September: never sum over months. The number of eligible pupils (ADAGE) is private and is not in the table.

**Grain**: `partition_month`, `department_name`.

KPI definition: [Student participation](../../../kpis/collective/student_eac_participation_rate.md).

{% docs table__exp_data_gouv__student_coverage %}{% enddocs %}
