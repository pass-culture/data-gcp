# Table: Schools: engagement and credit (data.gouv.fr)

The `exp_data_gouv__institution_activity` table gives the schools credited, those that booked, the credit granted and the credit spent since the start of the school year, by department of the school.

## Table description

Resource `institution_activity` of data.gouv.fr, read from [exp_base\_\_institution_activity](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__institution_activity/index.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. Every figure is cumulative since September: never sum over months.

**Grain**: `partition_month`, `department_name`.

KPI definition: [School participation](https://pass-culture.github.io/data-gcp/dbt/kpis/collective/institution_eac_participation_rate/index.md), [Credit consumption](https://pass-culture.github.io/data-gcp/dbt/kpis/collective/eac_credit_consumption_rate/index.md).

| name                       | data_type | description                                                                                                                                                                       |
| -------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month            | DATE      | Indicates the first day of the month the KPI refers to.                                                                                                                           |
| scholar_year               | STRING    | Scholar year (September to August) the `partition_month` belongs to.                                                                                                              |
| region_code                | STRING    | INSEE region code of the educational institution, derived from the department code via the region_department seed. Defaults to '-1' when not found.                               |
| region_name                | STRING    | Region name of the educational institution.                                                                                                                                       |
| department_code            | STRING    | Department code of the educational institution.                                                                                                                                   |
| department_name            | STRING    | Department name of the educational institution.                                                                                                                                   |
| total_institutions         | INT64     | Total number of institutions (schools) registered or eligible within the territory (at the given geographical granularity), for the specified month and school year.              |
| total_engaged_institutions | INT64     | Total cumulative number of "engaged" institutions (having made at least one booking) within the territory for the specified month and school year.                                |
| total_deposit              | NUMERIC   | Credit granted to the institutions of the territory for the row's scholar year (sum of all their educational deposits of that year), repeated on every month of the scholar year. |
| cumulative_amount_spent    | NUMERIC   | Cumulative total amount spent for collective bookings for the same geography from the start of the given school year up to and including the specified month.                     |
