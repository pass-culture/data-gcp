Block institution_activity: credited schools of the school year shown, schools that booked, collective bookings and amounts, share of the credit spent.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name                          | data_type | description                                                                                                                                                          |
| ----------------------------- | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| territory_code                | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.                                                                   |
| last_month                    | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.                                                                              |
| scholar_year                  | STRING    | School year shown (export_scholar_year): the school year of the last month, running or not (2026-2027 for 2026-11).                                                  |
| scholar_year_last_month       | DATE      | Last month of the school year read.                                                                                                                                  |
| total_institutions            | INT64     | Total number of institutions (schools) registered or eligible within the territory (at the given geographical granularity), for the specified month and school year. |
| total_engaged_institutions    | INT64     | Total cumulative number of "engaged" institutions (having made at least one booking) within the territory for the specified month and school year.                   |
| share_engaged_institutions    | INT64     | Credited schools that booked over credited schools, in %.                                                                                                            |
| total_collective_bookings     | INT64     | Confirmed collective bookings over the period of the block (school year, or since EXPORT_START_DATE for venues); null when under the statistical secret.             |
| total_collective_amount_spent | INT64     | Total amount spent for collective bookings.                                                                                                                          |
| share_deposit_spent           | INT64     | Credit spent over credit granted, in % (integer).                                                                                                                    |
