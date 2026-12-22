Block cultural_partner_booking: bookings received by the venues of the page since EXPORT_START_DATE, individual (used) and collective; a total is null when one of its months is under the statistical secret of businesses.

The base evaluates the secret at each territory level (a region can be secret while none of its departments is, and the reverse), so a page reads the row of its own level and never sums departments: FR the NAT row, a metropolitan region its REG row, a department or an overseas region (one department) its DEP row, COM the GROUP row.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name                          | data_type | description                                                                                                                                              |
| ----------------------------- | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| territory_code                | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.                                                       |
| last_month                    | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.                                                                  |
| is_individual_secret          | BOOLEAN   | True when the individual totals are secret (null).                                                                                                       |
| total_bookings                | INT64     | Used individual bookings received by the venues since EXPORT_START_DATE (January 2022); null when under the statistical secret.                          |
| total_revenue_amount          | INT64     | Revenue: sum of booking_intermediary_amount of used individual bookings that have an invoiced pricing included in a payment batch, at the row's grain.   |
| is_collective_secret          | BOOLEAN   | True when the collective totals are secret (null).                                                                                                       |
| total_collective_bookings     | INT64     | Confirmed collective bookings over the period of the block (school year, or since EXPORT_START_DATE for venues); null when under the statistical secret. |
| total_collective_amount_spent | INT64     | Total amount spent for collective bookings.                                                                                                              |
