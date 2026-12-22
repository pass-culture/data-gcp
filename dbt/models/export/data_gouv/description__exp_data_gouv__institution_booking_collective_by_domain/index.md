# Table: Collective bookings by educational domain (data.gouv.fr)

The `exp_data_gouv__institution_booking_collective_by_domain` table gives the confirmed collective bookings by educational domain and department of the school.

## Table description

Resource `institution_booking_collective_by_domain` of data.gouv.fr, read from [exp_base\_\_institution_booking_collective_by_domain](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__institution_booking_collective_by_domain/index.md). Closed school years only, from 2022-2023. Schools without a known department, or with a code missing from the referential, are in `non localisé`. A booking counts in each domain of its offer: never sum over domains.

**Grain**: `partition_month`, `educational_domain_name`, `department_name`.

KPI definition: [Collective bookings by domain](https://pass-culture.github.io/data-gcp/dbt/kpis/collective/eac_bookings_by_domain/index.md).

| name                      | data_type | description                                                                                                                                         |
| ------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month           | DATE      | Indicates the first day of the month the KPI refers to.                                                                                             |
| scholar_year              | STRING    | Scholar year (September to August) the `partition_month` belongs to.                                                                                |
| educational_domain_name   | STRING    | Unique name corresponding to the id of the educational domain of the collective offer or venue.                                                     |
| region_code               | STRING    | INSEE region code of the educational institution, derived from the department code via the region_department seed. Defaults to '-1' when not found. |
| region_name               | STRING    | Region name of the educational institution.                                                                                                         |
| department_code           | STRING    | Department code of the educational institution.                                                                                                     |
| department_name           | STRING    | Department name of the educational institution.                                                                                                     |
| total_collective_bookings | INT64     | Total number of EAC collective bookings for the given institution geography and educational domain in the specified month.                          |
