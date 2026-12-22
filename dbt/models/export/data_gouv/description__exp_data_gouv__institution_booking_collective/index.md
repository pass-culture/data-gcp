# Table: Collective bookings by school territory (data.gouv.fr)

The `exp_data_gouv__institution_booking_collective` table gives the confirmed collective bookings and their amounts, by department of the school.

## Table description

Resource `institution_booking_collective` of data.gouv.fr, read from [exp_base\_\_institution_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__institution_booking_collective/index.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`.

**Grain**: `partition_month`, `department_name`.

KPI definition: [Collective bookings](https://pass-culture.github.io/data-gcp/dbt/kpis/collective/eac_collective_bookings/index.md).

| name                          | data_type | description                                                                                                                                                                                                                        |
| ----------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month               | DATE      | Indicates the first day of the month the KPI refers to.                                                                                                                                                                            |
| scholar_year                  | STRING    | Scholar year (September to August) the `partition_month` belongs to.                                                                                                                                                               |
| region_code                   | STRING    | INSEE region code of the educational institution, derived from the department code via the region_department seed. Defaults to '-1' when not found.                                                                                |
| region_name                   | STRING    | Region name of the educational institution.                                                                                                                                                                                        |
| department_code               | STRING    | Department code of the educational institution.                                                                                                                                                                                    |
| department_name               | STRING    | Department name of the educational institution.                                                                                                                                                                                    |
| total_collective_bookings     | INT64     | Number of collective bookings created in the month that are confirmed (confirmed, used, pending reimbursement or reimbursed). A booking created before its scholar year starts is counted in the first month of that scholar year. |
| total_collective_amount_spent | NUMERIC   | Total amount spent for collective bookings.                                                                                                                                                                                        |
