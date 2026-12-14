---
title: Students eligible and engaged in EAC (export base)
description: Description of the `exp_base__student_coverage` table, the ADAGE counts of eligible and engaged students, kept apart from the pass Culture counts.
---

{% docs description__exp_base__student_coverage %}

# Table: Students eligible and engaged in EAC (export base)

The `exp_base__student_coverage` table holds, by school year, month and school department, the ADAGE counts of students eligible for the collective part of the pass Culture and of students engaged in at least one EAC action.

{% enddocs %}

## Table description

**Grain**: `partition_month`, `scholar_year`, `department_name` (one `scholar_year` per `partition_month`; `region_*` and `academy_name` are attributes of the department).

- **Source**: ADAGE statistics (Ministry of Education), last daily snapshot of each month (`metrics_student__coverage`); complete months only. Department aggregates, not individuals: no perturbation, as in `external_reporting__eac_coverage`.
- **Stocks**: both counts run since the start of the school year; never sum them over months.
- **Not our source**: [exp_vidoc_student__coverage](../vidoc/description__exp_vidoc_student__coverage.md) sends both counts to VIDOC. Open data and the institutional site publish the engaged students and the share engaged, not `total_eligible_students`.

Rules on eligible levels, known ADAGE gaps and overseas collectivities: see [exp_vidoc_student__coverage](../vidoc/description__exp_vidoc_student__coverage.md).

{% docs table__exp_base__student_coverage %}{% enddocs %}
