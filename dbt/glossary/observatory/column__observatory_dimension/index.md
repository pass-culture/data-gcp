# Observatory site exports: dimensions

Page, period, series and breakdown keys, and secret flags, of the exp_observatory\_\_\* tables.

**observatory\_\_territory_code**: Page code of the observatory site: FR, R84 (region), R01 (overseas region), D69 (department), COM.

**observatory\_\_last_month**: Last month of the export (export_last_month): the semester cut-off, 2026-12 in January.

**observatory\_\_scholar_year**: School year shown (export_scholar_year): the school year of the last month, running or not (2026-2027 for 2026-11).

**observatory\_\_scholar_year_last_month**: Last month of the school year read.

**observatory\_\_snapshot_month**: Month of the ADAGE snapshot read.

**observatory\_\_quarter_month**: First month of the quarter of expiration.

**observatory\_\_period**: Quarter, YYYY-Qn (2026-Q4).

**observatory\_\_age_label**: Age shown on the site: milestone_age - 1 (« 17 ans » for 18, « 18 ans » for 19).

**observatory\_\_engaged_share_scholar_year**: School year of the point: the year shown (export_scholar_year) or the previous one.

**observatory\_\_item_rank**: Rank of the row in the page, 1 = largest; « Autres » comes last.

**observatory\_\_item_code**: Internal code of the row, stable from one file to the next; autres for « Autres ».

**observatory\_\_item_label**: Public label of the row (exp_base\_\_label\_\* tables), the code when it has none.

**observatory\_\_grouped_labels**: Labels grouped in « Autres »; empty on the other rows.

**observatory\_\_is_individual_secret**: True when the individual totals are secret (null).

**observatory\_\_is_collective_secret**: True when the collective totals are secret (null).
