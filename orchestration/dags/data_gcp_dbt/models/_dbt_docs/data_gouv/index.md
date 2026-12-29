---
title: data.gouv.fr exports
description: passe Culture datasets published as open data on data.gouv.fr, their tables, schemas and publication process.
---

## data.gouv.fr exports

passe Culture publishes open data on [data.gouv.fr](https://www.data.gouv.fr), tagged `culture`: indicators on the young beneficiaries, the cultural partners and the schools, by month and territory.

**Scope**: the indicators of the [observatory pages](../observatory/index.md), not all those of VIDOC, plus the most booked books (`beneficiary_booking_by_isbn`). The files give them by month and department, so that the pages can be recomputed. `beneficiary` keeps the age, QPV and density splits published since November 2026. `diversity` and `diversity_by_category` lose the QPV and density splits in schema 2.0.0, and the new resources have none. Amounts are only published as overall totals (credit granted and spent at expiration, bookings received by the partners, school bookings and credit), not by category, domain or format. Rates based on a private total (coverage rate, share of pupils) are shown on the pages only.

The first four resources below are public since November 2026. The others, and schema 2.0.0 of the two diversity resources, are ready in the code and are published by hand with the next update, once the source tables are complete in the new infrastructure.

Only passe Culture data is published. The INSEE population estimates used as the coverage rate denominator are not republished; their computation is public in [data-insee-population](https://github.com/pass-culture/data-insee-population). The number of pupils eligible to the collective part (ADAGE) is not published either.

### Resources

| Resource (CSV) | Content | dbt model | KPIs |
|---|---|---|---|
| `beneficiary` | Monthly stock of beneficiaries and active beneficiaries, by department, age, QPV and density | [exp_data_gouv__beneficiary](../models/export/data_gouv/description__exp_data_gouv__beneficiary.md) | [Ever-credited](../kpis/beneficiaries/ever_credited_beneficiaries.md) and [active](../kpis/beneficiaries/active_beneficiaries.md) beneficiaries |
| `beneficiary_coverage` | Beneficiaries who reached an age (16 to 19) over the last 12 months, by department | [exp_data_gouv__beneficiary_coverage](../models/export/data_gouv/description__exp_data_gouv__beneficiary_coverage.md) | [Coverage rate](../kpis/beneficiaries/beneficiary_coverage_rate.md) numerator |
| `diversity` | Beneficiaries whose credit expired in the month, those who booked in 3+ categories, and the credit granted and spent, by department | [exp_data_gouv__diversity](../models/export/data_gouv/description__exp_data_gouv__diversity.md) | [Diversity rate (3+ categories)](../kpis/diversity/diversity_3plus_categories.md), [amount granted and spent](../kpis/usage/credit_amount_at_expiration.md) |
| `diversity_by_category` | Same population, by offer category booked and department | [exp_data_gouv__diversity_by_category](../models/export/data_gouv/description__exp_data_gouv__diversity_by_category.md) | [Booking share by category](../kpis/diversity/booking_share_by_category.md) |
| `beneficiary_booking` | Used individual bookings by month, department of residence and offer category | [exp_data_gouv__beneficiary_booking](../models/export/data_gouv/description__exp_data_gouv__beneficiary_booking.md) | [Individual bookings by category](../kpis/usage/individual_bookings_beneficiary_territory.md) |
| `beneficiary_booking_by_isbn` | 5,000 most booked books (ISBN) of each quarter, France as a whole | [exp_data_gouv__beneficiary_booking_by_isbn](../models/export/data_gouv/description__exp_data_gouv__beneficiary_booking_by_isbn.md) | [Individual bookings by category](../kpis/usage/individual_bookings_beneficiary_territory.md) |
| `cultural_partner_activity` | Active cultural partners by channel, and partners ever activated, by department | [exp_data_gouv__cultural_partner_activity](../models/export/data_gouv/description__exp_data_gouv__cultural_partner_activity.md) | [Active](../kpis/partners/active_cultural_partners.md) and [activated](../kpis/partners/activated_cultural_partners.md) partners |
| `cultural_partner_activity_by_type` | Active partners by type (no label rows) | [exp_data_gouv__cultural_partner_activity_by_type](../models/export/data_gouv/description__exp_data_gouv__cultural_partner_activity_by_type.md) | [Partners by type](../kpis/partners/active_cultural_partners_by_type.md) |
| `cultural_partner_booking_individual` | Individual bookings and revenue by territory of the venue (department, region, France) | [exp_data_gouv__cultural_partner_booking_individual](../models/export/data_gouv/description__exp_data_gouv__cultural_partner_booking_individual.md) | [Bookings](../kpis/partners/individual_bookings_venue_territory.md) and [revenue](../kpis/partners/individual_revenue_venue_territory.md) by venue territory |
| `cultural_partner_booking_collective` | Collective bookings and amounts by territory of the venue (department, region, France) | [exp_data_gouv__cultural_partner_booking_collective](../models/export/data_gouv/description__exp_data_gouv__cultural_partner_booking_collective.md) | [Collective bookings](../kpis/collective/eac_collective_bookings.md) |
| `institution_activity` | Schools credited and engaged, credit granted and spent since the start of the school year, by department | [exp_data_gouv__institution_activity](../models/export/data_gouv/description__exp_data_gouv__institution_activity.md) | [School participation](../kpis/collective/institution_eac_participation_rate.md), [credit consumption](../kpis/collective/eac_credit_consumption_rate.md) |
| `institution_booking_collective` | Collective bookings and amounts by department of the school | [exp_data_gouv__institution_booking_collective](../models/export/data_gouv/description__exp_data_gouv__institution_booking_collective.md) | [Collective bookings](../kpis/collective/eac_collective_bookings.md) |
| `institution_booking_collective_by_domain` | Same bookings by educational domain | [exp_data_gouv__institution_booking_collective_by_domain](../models/export/data_gouv/description__exp_data_gouv__institution_booking_collective_by_domain.md) | [Bookings by domain](../kpis/collective/eac_bookings_by_domain.md) |
| `institution_booking_collective_by_format` | Same bookings by offer format | [exp_data_gouv__institution_booking_collective_by_format](../models/export/data_gouv/description__exp_data_gouv__institution_booking_collective_by_format.md) | [Bookings by format](../kpis/collective/eac_bookings_by_format.md) |
| `student_coverage` | Pupils who took part since the start of the school year, by department of the school | [exp_data_gouv__student_coverage](../models/export/data_gouv/description__exp_data_gouv__student_coverage.md) | [Student participation](../kpis/collective/student_eac_participation_rate.md) numerator |

Every model reads the same base `exp_base__*` (see [A single perturbed base](../references/statistical_confidentiality.md#a-single-perturbed-base-for-every-export)), so the published figures are the ones passe Culture uses in all its reporting.

### Format

- **First month**: May 2021 for `beneficiary` and `beneficiary_coverage` (national opening of the individual credit at 18; the 2019-2021 pilot is not published), May 2023 for `diversity` and `diversity_by_category` (first expirations of the credits granted since May 2021), January 2022 for bookings, June 2023 for partner counts (first full 365-day window), September 2022 for schools. Set in the models with `data_gouv_month_filter` and `data_gouv_school_year_filter`.
- **Months**: published each semester, up to the end of June and the end of December. The tables keep every closed month (the current month is excluded); the cut-off is applied by `data_gouv/export_csv.py --last-month`.
- **Quarters**: `beneficiary_booking_by_isbn` is by quarter (`partition_quarter`, first day of the quarter), closed quarters only.
- **School years**: the resources on schools only hold closed school years (September to August). The January publication adds the school year closed the summer before; the July one adds nothing to them.
- **Geography**: INSEE COG codes as strings, so that data.gouv.fr detects them (`region_code` zero-padded, e.g. `01` for Guadeloupe). Codes are empty for non-localised beneficiaries (label `non localisé` kept so that totals stay complete) and overseas collectivities (975, 977, 978, 986, 987, 988) have an empty `region_code` and the region label `Collectivités d'outre-mer`.
- **CSV**: UTF-8, comma separator, ISO dates (first day of the month), lowercase booleans; an empty cell means "unknown", never zero.

### Data protection

Each rule is applied once, in the base:

| Resources | Rule |
|---|---|
| `beneficiary`, `beneficiary_coverage`, `diversity`, `diversity_by_category` | Cell key perturbation; the amounts of `diversity` are exact, hence by department only, without the cells under 5 young people |
| `beneficiary_booking` | Low count rule: the base cells with fewer than 5 young people who booked in the category since 2022 are left out of the department sums |
| `beneficiary_booking_by_isbn` | Top 5,000 of each quarter only, without the books under 5 bookers |
| `cultural_partner_booking_*` | Statistical secret of businesses: figures empty (`is_statistic_secret`) |
| `cultural_partner_activity*`, `institution_*`, `student_coverage` | None: counts of venues and schools, school headcounts and public credit |

Counts of people are protected with the [Cell Key Perturbation method](../references/statistical_confidentiality.md): a published count is 0 or >= 5, and nested counts are capped at their parent count. Rows whose counts are all 0 are left out of the perturbed base: rows only exist for cells with at least one young person, so a published all-zero row would reveal a cell of 1 to 5 people perturbed to 0. A missing combination reads as 0 or a very small count; sums are unchanged. dbt tests on each model check the grain, the 0 or >= 5 rule, the nested caps and the code formats.

### Schemas

Each resource has a [Table Schema](https://specs.frictionlessdata.io/table-schema/) in French (field titles, definitions, constraints), generated by [`data_gouv/build_schemas.py`](https://github.com/pass-culture/data-gcp/tree/master/data_gouv) and versioned under `data_gouv/schemas/<resource>/<version>/schema.json`. The `exp_data_gouv__*` models have an enforced dbt contract, so a column change fails the build: bump the version of the resource, regenerate, and update the resource `schema` on data.gouv.fr.

The latest version of each schema is also the list of what `export_csv.py` and `publish.py` publish. `orchestration/tests/test_data_gouv_schemas.py` checks that schemas and models have the same columns, and that no private total (INSEE population, eligible pupils) is in them.

### Publication

See the [data_gouv README](https://github.com/pass-culture/data-gcp/tree/master/data_gouv) for the export and upload process.
