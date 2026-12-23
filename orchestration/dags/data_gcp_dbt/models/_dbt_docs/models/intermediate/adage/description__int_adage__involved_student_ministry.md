---
title: ADAGE pupils and institutions by ministry and sector
description: Description of the `int_adage__involved_student_ministry` table.
---

{% docs description__int_adage__involved_student_ministry %}
Daily snapshot of the ADAGE `stats-pass-culture-ministere` route: engaged and
eligible pupils and institutions, by territory (national, region, academy,
department), ministry of supervision and public or private sector.

Each territory has three grains, told apart by null columns:

- `ministry_code` null: the whole territory;
- `sector_code` null: one ministry;
- both set: one ministry in one sector.

Rows with a `level_id` detail the pupils of one school level; their
institution columns are null. Pupil counts are distinct counts and do not add
up across grains: use the row of the grain you need. Ministry and sector pairs
with no data are dropped.
{% enddocs %}
