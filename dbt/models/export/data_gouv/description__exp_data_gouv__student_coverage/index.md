# Table: Pupils who took part in a collective project (data.gouv.fr)

The `exp_data_gouv__student_coverage` table counts the pupils who took part in at least one collective project since the start of the school year, by department of the school.

## Table description

Resource `student_coverage` of data.gouv.fr, read from [exp_base\_\_student_coverage](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__student_coverage/index.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. Cumulative since September: never sum over months. The number of eligible pupils (ADAGE) is private and is not in the table.

**Grain**: `partition_month`, `department_name`.

KPI definition: [Student participation](https://pass-culture.github.io/data-gcp/dbt/kpis/collective/student_eac_participation_rate/index.md).

| name                   | data_type | description                                                                                                                                         |
| ---------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month        | DATE      | Indicates the first day of the month the KPI refers to.                                                                                             |
| scholar_year           | STRING    | Scholar year (September to August) the `partition_month` belongs to.                                                                                |
| region_code            | STRING    | INSEE region code of the educational institution, derived from the department code via the region_department seed. Defaults to '-1' when not found. |
| region_name            | STRING    | Region name of the educational institution.                                                                                                         |
| department_code        | STRING    | Department code of the educational institution.                                                                                                     |
| department_name        | STRING    | Department name of the educational institution.                                                                                                     |
| total_engaged_students | INT64     | Total number of students who participated in at least one EAC activity within the territory for the specified month and school year.                |
