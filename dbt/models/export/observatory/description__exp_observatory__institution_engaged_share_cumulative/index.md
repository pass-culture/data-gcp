Series of the block institution_activity: cumulative share of the credited schools that booked at least once since September, by month, for the school year shown (scholar_year) and the whole previous school year, which the site draws for comparison.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name                       | data_type | description                                                                                        |
| -------------------------- | --------- | -------------------------------------------------------------------------------------------------- |
| territory_code             | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM. |
| last_month                 | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.            |
| scholar_year               | STRING    | School year of the point: the year shown (export_scholar_year) or the previous one.                |
| partition_month            | DATE      | Indicates the first day of the month the KPI refers to.                                            |
| share_engaged_institutions | FLOAT64   | Credited schools that booked over credited schools, in %.                                          |
