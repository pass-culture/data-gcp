# Table: Collective bookings by school territory (export base)

The `exp_base__institution_booking_collective` table holds the confirmed collective (EAC) bookings and their amount by month, scholar year and **school** territory. It is the single source of these figures for every export.

## Table description

- **No statistical secret**: school counts and public credit, not data about people or businesses, as in external reporting.
- **Read by** [exp_vidoc\_\_institution_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_institution_booking_collective/index.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc\_\_institution_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_institution_booking_collective/index.md).

| name                          | data_type | description                                                                                                                                                                                                                        |
| ----------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month               |           | Indicates the first day of the month the KPI refers to.                                                                                                                                                                            |
| scholar_year                  |           | Scholar year (September to August) the `partition_month` belongs to.                                                                                                                                                               |
| institution_region_name       |           | Region name of the educational institution.                                                                                                                                                                                        |
| institution_region_code       |           | INSEE region code of the educational institution, derived from the department code via the region_department seed. Defaults to '-1' when not found.                                                                                |
| institution_department_name   |           | Department name of the educational institution.                                                                                                                                                                                    |
| institution_department_code   |           | Department code of the educational institution.                                                                                                                                                                                    |
| institution_academy_name      |           | Academy name of the educational institution.                                                                                                                                                                                       |
| total_collective_bookings     |           | Number of collective bookings created in the month that are confirmed (confirmed, used, pending reimbursement or reimbursed). A booking created before its scholar year starts is counted in the first month of that scholar year. |
| total_collective_amount_spent |           | Total amount spent for collective bookings.                                                                                                                                                                                        |
| total_actions                 |           | Number of confirmed collective bookings whose action (stock beginning date) takes place in the month. Future months give a forecast.                                                                                               |
| total_action_amount           |           | Amount of the confirmed collective bookings whose action takes place in the month.                                                                                                                                                 |
