---
title: Observatory exports
description: Tables and JSON files of the territory pages of the passe Culture observatory, their rules, periods and data protection.
---

## Observatory exports

The observatory publishes one page per territory on the passe Culture website: 116 pages, for France, the 13 metropolitan regions, the 5 overseas regions (one department each, one page), the 96 metropolitan departments, and one page for the overseas collectivities (975, 977, 978, 986, 987, 988).

The site computes nothing. Totals, shares, ranks and the « Autres » rows are computed in dbt, and the site reads the JSON files at build time.

```
exp_base__*          perturbed base, secret rules applied once, shared by every export
   │  sum of the departments of each page, shares, ranks, « Autres »
   ▼
exp_observatory__*   one table per block of the page (dataset export_observatory_{env})
   │  job export_observatory: assemble, check against the JSON Schema
   ▼
GCS                  <prefix>/<period>/manifest.json, territories.json, territories/<code>.json
   ▼
Website build
```

### Blocks

A table `exp_observatory__<block>` gives the block `<block>` of the file, unless stated otherwise, and a field of the file is a column of the table. "Last month" is the cut-off month of the export.

| Block | Content | Window | KPI |
|---|---|---|---|
| [beneficiary](../models/export/observatory/description__exp_observatory__beneficiary.md) | Ever-credited and active beneficiaries, shares of the active ones in a QPV and in a rural municipality | Last month | [Ever-credited](../kpis/beneficiaries/ever_credited_beneficiaries.md), [active](../kpis/beneficiaries/active_beneficiaries.md) |
| [beneficiary_coverage](../models/export/observatory/description__exp_observatory__beneficiary_coverage.md) | Coverage rate at 18 (`milestone_age` 19) and 17 (`milestone_age` 18) | 24 months | [Coverage rate](../kpis/beneficiaries/beneficiary_coverage_rate.md) |
| [cultural_partner_activity](../models/export/observatory/description__exp_observatory__cultural_partner_activity.md) | Active partners by channel, partners ever activated | Last month | [Active](../kpis/partners/active_cultural_partners.md), [activated](../kpis/partners/activated_cultural_partners.md) |
| [cultural_partner_activity_by_type](../models/export/observatory/description__exp_observatory__cultural_partner_activity_by_type.md) | Active partners of the 8 largest types | Last month | [Partners by type](../kpis/partners/active_cultural_partners_by_type.md) |
| [cultural_partner_booking](../models/export/observatory/description__exp_observatory__cultural_partner_booking.md) | Individual and collective bookings and amounts received by the venues | Since January 2022 | [Bookings](../kpis/partners/individual_bookings_venue_territory.md) and [revenue](../kpis/partners/individual_revenue_venue_territory.md) by venue, [collective bookings](../kpis/collective/eac_collective_bookings.md) |
| [beneficiary_booking](../models/export/observatory/description__exp_observatory__beneficiary_booking.md) | Used bookings of the young people living there: 5 largest categories and « Autres » | Since January 2022 | [Bookings by category](../kpis/usage/individual_bookings_beneficiary_territory.md) |
| [diversity](../models/export/observatory/description__exp_observatory__diversity.md) | Expired credits, share of young people who booked in 3 categories or more | Expirations over 12 months | [Diversity rate](../kpis/diversity/diversity_3plus_categories.md) |
| [diversity_by_category](../models/export/observatory/description__exp_observatory__diversity_by_category.md) | Share who booked in each of the 6 largest categories | Expirations over 12 months | [Booking share by category](../kpis/diversity/booking_share_by_category.md) |
| [diversity_amount](../models/export/observatory/description__exp_observatory__diversity_amount.md) | Average amount granted and spent, by quarter of expiration | 9 complete quarters | [Amount granted and spent](../kpis/usage/credit_amount_at_expiration.md) |
| [institution_activity](../models/export/observatory/description__exp_observatory__institution_activity.md), with its series in [institution_engaged_share_cumulative](../models/export/observatory/description__exp_observatory__institution_engaged_share_cumulative.md) | Credited schools, schools that booked, collective bookings and amounts, share of the credit spent | School year shown; the series adds the previous one | [Participation](../kpis/collective/institution_eac_participation_rate.md), [credit consumption](../kpis/collective/eac_credit_consumption_rate.md), [bookings](../kpis/collective/eac_collective_bookings.md) |
| [student_coverage](../models/export/observatory/description__exp_observatory__student_coverage.md) | Pupils who took part in a collective project, and their share | Last ADAGE snapshot of the school year shown | [Student participation](../kpis/collective/student_eac_participation_rate.md) |
| [institution_booking_collective_by_domain](../models/export/observatory/description__exp_observatory__institution_booking_collective_by_domain.md) | Collective bookings: 5 largest domains and « Autres » | School year shown | [Bookings by domain](../kpis/collective/eac_bookings_by_domain.md) |
| [institution_booking_collective_by_format](../models/export/observatory/description__exp_observatory__institution_booking_collective_by_format.md) | Collective bookings: 5 largest formats and « Autres » | School year shown | [Bookings by format](../kpis/collective/eac_bookings_by_format.md) |

### Calculation rules

- **Territories.** [territory_department](../models/export/observatory/description__exp_observatory__territory_department.md) lists the departments of each page. Counts are summed over these departments, and shares are computed after the sum, never as an average of shares.
- **Venue bookings are never summed.** Each page reads the row of its own level in the base, because a masked department would be missing from the sum.
- **Domains and formats overlap.** A booking counts once in each domain (or format) of its offer, so the shares are over the sum of the counts, not over the number of bookings.
- **Coverage can exceed 100%.** The rate is not capped. It covers the departments with an INSEE population estimate (French Polynesia has none).
- **Rounding.** Values are stored as displayed: whole euros, whole percentages in breakdowns, one decimal in the coverage and school series and in the format shares. Rounded shares may not add up to exactly 100.

### Same figures as the other exports

Every block reads `exp_base__*`, as the other exports do, so a department has the same counts everywhere. One difference is expected for France: the summed blocks add up the departments, so people and partners without a known department are left out. The other exports keep them in their national totals, which can be slightly higher. `cultural_partner_booking` is not concerned: its France row counts every venue.

### Data protection

The secret rules are applied once, in the base (see [Statistical confidentiality](../references/statistical_confidentiality.md)). The observatory tables mask nothing more; they carry the status of the base to the files.

| Figures | Rule |
|---|---|
| Counts of young people | Perturbed (cell key method) |
| Bookings by category | Low count rule (5 bookers), masked cells left out of the sums |
| Amounts at expiration | Rows under 5 young people left out of both sides of the average |
| Bookings and amounts received by venues | Statistical secret of businesses: null in the file, with the status `secret` |
| Partner counts, schools and collective bookings by school | No secret |
| INSEE population, eligible pupils (ADAGE) | Never in the files: only the rates are published |

In the files, a missing value is null and explained: `secret_status` for a whole block, `field_status` for one field, with the value `secret` or `not_available`.

### Period

- **Last month.** The dbt variable `export_last_month` (`YYYY-MM`), by default the month before the run date.
- **School year shown.** The school year of the last month, September to August, even if it is still running: 2026-2027 for a December 2026 cut-off, with figures from September to December. The curve of schools that booked also shows the previous school year.
- **Folder.** `2026-S2` for a December cut-off, `2027-S1` for June. Any other month keeps its own name (`2026-11`) and is a sample.

### Export

`dbt_run_dag` rebuilds the tables. The DAG `export_observatory` is started by hand and runs the job [`export_observatory`](https://github.com/pass-culture/data-gcp/tree/master/jobs/etl_jobs/internal/export_observatory), which:

1. reads the tables, and stops if one has no row for France or is at another month than `last_month`;
2. builds `manifest.json` (period and key figures), `territories.json` (the 116 pages) and one file per territory;
3. checks every file against the [JSON Schema](https://github.com/pass-culture/data-gcp/blob/master/jobs/etl_jobs/internal/export_observatory/schema/observatory.schema.json), the contract shared with the website, and writes nothing if one is invalid;
4. writes the files, then `latest.json`, a copy of the last manifest.

Running the job again for a period overwrites its files.

### Change a block

1. Put any new figure or secret rule in `exp_base__*` first, so that every export can read it.
2. Update the `exp_observatory__*` model, its `_schema` yml and its description page.
3. Update `core/config.py`, the JSON Schema and the tests of the job. An added field is a minor version of the contract; a renamed or removed one is a major version, to agree with the website team first.
