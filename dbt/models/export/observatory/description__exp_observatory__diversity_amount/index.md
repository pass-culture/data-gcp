Series of the block diversity_amount: average amount granted and spent by the young people whose credit expired in the quarter, over the 9 last complete quarters. Every page has the 9 quarters: a quarter without young people whose credit expired has null averages.

Display layer of the observatory export: values as published on the site (shares from 0 to 100 rounded as on screen, amounts in whole euros, public labels). The raw values are in export_base.

## Table description

| name                                  | data_type | description                                                                                        |
| ------------------------------------- | --------- | -------------------------------------------------------------------------------------------------- |
| territory_code                        | STRING    | Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM. |
| last_month                            | DATE      | Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.            |
| quarter_month                         | DATE      | First month of the quarter of expiration.                                                          |
| period                                | STRING    | Quarter, YYYY-Qn (2026-Q4).                                                                        |
| avg_deposit_amount_at_expiration      | INT64     | Average amount granted over the whole pass Culture life, in euros (série « Octroyé »).             |
| avg_actual_amount_spent_at_expiration | INT64     | Average amount spent, in euros (série « Dépensé »).                                                |
