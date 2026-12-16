---
title: Staging ADAGE pupils with plausible volumes
description: Description of the `int_stg_synthetic__adage_involved_student` table.
---

{% docs description__int_stg_synthetic__adage_involved_student %}
Staging only. Copy of the raw `adage_involved_student` table where the pupils of
the department rows come from INSEE instead of the ADAGE sandbox (about 12,700
eligible pupils in France, none engaged). On staging, every
`source("raw_eu9", "adage_involved_student")` reads this table (see
`macros/stg_synthetic_data/source.sql`).
{% enddocs %}

## Rule

- eligible pupils (`total_involved_students`): the 11 to 17 year olds of the department, estimated as its 15-17 year olds x 7/3 (latest `population_department` snapshot); the TOTAL row is their sum;
- engaged pupils (`involved_students`): 15 % of them in September, +5 points a month up to 65 % in July, +/- 20 % by department;
- academy and region rows are unchanged.
