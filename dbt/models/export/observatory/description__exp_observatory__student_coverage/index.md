Block student_coverage: pupils who took part in a collective project in the school year shown, and their share of the eligible pupils (ADAGE). The number of eligible pupils is private: only the share leaves the table.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name                   | data_type | description                                                                                                                          |
| ---------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| territory_code         | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.                                   |
| last_month             | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.                                              |
| scholar_year           | STRING    | School year shown (export_scholar_year): the school year of the last month, running or not (2026-2027 for 2026-11).                  |
| snapshot_month         | DATE      | Month of the ADAGE snapshot read.                                                                                                    |
| total_engaged_students | INT64     | Total number of students who participated in at least one EAC activity within the territory for the specified month and school year. |
| share_engaged_students | INT64     | Over eligible pupils, in % (integer).                                                                                                |
