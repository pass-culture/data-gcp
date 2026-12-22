# Table: Individual bookings by territory of residence (data.gouv.fr)

The `exp_data_gouv__beneficiary_booking` table gives the used individual bookings of the young people, by month of use, territory of residence and offer category.

## Table description

Resource `beneficiary_booking` of data.gouv.fr, read from [exp_base\_\_beneficiary_booking](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__beneficiary_booking/index.md). Summed to the department, without QPV nor density split, which stay in the base. Cells under the low count rule (`is_low_count`) are left out of the sums. Closed months only, from January 2022.

**Grain**: `partition_month`, `department_name`, `offer_category_id`.

KPI definition: [Individual bookings by category](https://pass-culture.github.io/data-gcp/dbt/kpis/usage/individual_bookings_beneficiary_territory/index.md).

| name                | data_type | description                                                                                                                                                                                                                                                                         |
| ------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month     | DATE      | Indicates the first day of the month the KPI refers to.                                                                                                                                                                                                                             |
| region_code         | STRING    | Region code of the user's registered address.                                                                                                                                                                                                                                       |
| region_name         | STRING    | Region name of the user's registered address.                                                                                                                                                                                                                                       |
| department_code     | STRING    | Department code associated with the user's registered address.                                                                                                                                                                                                                      |
| department_name     | STRING    | Department name associated with the user's registered address.                                                                                                                                                                                                                      |
| offer_category_id   | STRING    | Identifier of the offer category, which groups offer subcategories (offer_subcategory_id): the cultural partner picks the subcategory from a predefined list when creating the offer, and the category follows from it. Rows of retired subcategories can carry a retired category. |
| total_used_bookings | INT64     | Number of used individual bookings (booking_is_used), counted on the month of use, for the row's cell.                                                                                                                                                                              |
