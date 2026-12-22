Breakdown of the block institution_booking_collective_by_format: collective bookings of the schools in the school year shown, by format: the 5 first and « Autres ». A booking counts in each format of its offer: the share is over the sum of the counts.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name           | data_type | description                                                                                                         |
| -------------- | --------- | ------------------------------------------------------------------------------------------------------------------- |
| territory_code | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.                  |
| last_month     | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.                             |
| scholar_year   | STRING    | School year shown (export_scholar_year): the school year of the last month, running or not (2026-2027 for 2026-11). |
| item_rank      | INT64     | Rank of the row in the page, 1 = largest; « Autres » comes last.                                                    |
| item_code      | STRING    | Internal code of the row, stable from one file to the next; autres for « Autres ».                                  |
| item_label     | STRING    | Public label of the row (exp_base\_\_label\_\* tables), the code when it has none.                                  |
| item_value     | INT64     | Count of the row.                                                                                                   |
| item_share     | FLOAT64   | Share of the row in the page, in % (integer, one decimal for formats).                                              |
| grouped_labels | ARRAY     | Labels grouped in « Autres »; empty on the other rows.                                                              |
