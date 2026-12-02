# Table: Students eligible and engaged in EAC (export base)

The `exp_base__student_coverage` table holds, by school year, month and school department, the ADAGE counts of students eligible for the collective part of the pass Culture and of students engaged in at least one EAC action.

## Table description

**Grain**: `partition_month`, `scholar_year`, `department_name` (one `scholar_year` per `partition_month`; `region_*` and `academy_name` are attributes of the department).

- **Source**: ADAGE statistics (Ministry of Education), last daily snapshot of each month (`metrics_student__coverage`); complete months only. Department aggregates, not individuals: no perturbation, as in `external_reporting__eac_coverage`.
- **Stocks**: both counts run since the start of the school year; never sum them over months.
- **Not our source**: [exp_vidoc_student\_\_coverage](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_student__coverage/index.md) sends both counts to VIDOC. Open data and the institutional site publish the engaged students and the share engaged, not `total_eligible_students`.

Rules on eligible levels, known ADAGE gaps and overseas collectivities: see [exp_vidoc_student\_\_coverage](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_student__coverage/index.md).

| name                    | data_type | description                                                                                                                                  |
| ----------------------- | --------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month         |           | Indicates the first day of the month the KPI refers to.                                                                                      |
| scholar_year            |           | Scholar year of the deposit.                                                                                                                 |
| region_code             |           | The official code of the region (région) containing the IRIS area.                                                                           |
| region_name             |           | The official name of the region containing the IRIS area.                                                                                    |
| academy_name            |           | The name of the educational academy (académie) associated with the IRIS area.                                                                |
| department_code         |           | The official code of the department (département) containing the IRIS area.                                                                  |
| department_name         |           | The official name of the department containing the IRIS area.                                                                                |
| total_eligible_students |           | Total number of students eligible for EAC (Education Artistique et Culturelle) within the territory for the specified month and school year. |
| total_engaged_students  |           | Total number of students who participated in at least one EAC activity within the territory for the specified month and school year.         |
