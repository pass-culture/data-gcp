---
title: VIDOC exports
description: Tables exported to VIDOC, the Ministry of Culture dashboard, and how they relate to the open data published on data.gouv.fr.
---

## VIDOC exports

VIDOC is the Ministry of Culture dashboard. pass Culture feeds it with the `exp_vidoc__*` tables (BigQuery dataset `export_vidoc_{env}`). The lot 1 tables are also sent to the ministry S3 bucket by the `export_vidoc` DAG, which only sends the columns validated by VIDOC (lot 1, then lot 2.1, then lot 2.2).

The KPIs computed from these tables are defined in [KPIs](../kpis/index.md).

### Tables

| Domain | Tables | Lot | Also published on data.gouv.fr |
|---|---|---|---|
| Beneficiaries | [beneficiary](../models/export/vidoc/description__exp_vidoc_beneficiary.md), [beneficiary_coverage](../models/export/vidoc/description__exp_vidoc_beneficiary__coverage.md), [population_coverage](../models/export/vidoc/description__exp_vidoc_population__coverage.md) | 1 | `beneficiary`, `beneficiary_coverage` (the INSEE population, kept apart in `exp_base__population_coverage`, is not republished) |
| Diversity | [diversity](../models/export/vidoc/description__exp_vidoc_diversity.md), [diversity_by_category](../models/export/vidoc/description__exp_vidoc_diversity__by_category.md) | 1 (3+ categories), 2 (amounts, 1+ to 5+, spent share) | `diversity` (3+ categories only), `diversity_by_category`, `diversity_amount` (amounts by department) |
| Usage | [beneficiary_booking](../models/export/vidoc/description__exp_vidoc_beneficiary_booking.md) | 2 | `beneficiary_booking` (bookings only, by department) |
| Cultural partners | [cultural_partner_activity](../models/export/vidoc/description__exp_vidoc_cultural_partner_activity.md), [cultural_partner_activity_by_type](../models/export/vidoc/description__exp_vidoc_cultural_partner_activity_by_type.md), [cultural_partner_list](../models/export/vidoc/description__exp_vidoc_cultural_partner_list.md), [cultural_partner_booking_individual](../models/export/vidoc/description__exp_vidoc_cultural_partner_booking_individual.md) | 2 | all but the partner list, with the observatory columns only |
| Collective (EAC) | [student_coverage](../models/export/vidoc/description__exp_vidoc_student__coverage.md), [institution_activity](../models/export/vidoc/description__exp_vidoc_institution__activity.md), [institution_booking_collective](../models/export/vidoc/description__exp_vidoc_institution_booking_collective.md), [cultural_partner_booking_collective](../models/export/vidoc/description__exp_vidoc_cultural_partner_booking_collective.md), [institution_booking_collective_by_domain](../models/export/vidoc/description__exp_vidoc_institution_booking_collective_by_domain.md), [institution_booking_collective_by_format](../models/export/vidoc/description__exp_vidoc_institution_booking_collective_by_format.md), [cultural_partner_offer_collective](../models/export/vidoc/description__exp_vidoc_cultural_partner_offer_collective.md) | 2 | all but the collective offers, with the observatory columns only |
| Tops | [cultural_partner_top_offer](../models/export/vidoc/description__exp_vidoc__cultural_partner_top_offer.md), [cultural_partner_top_offer_category](../models/export/vidoc/description__exp_vidoc__cultural_partner_top_offer_category.md), [cultural_partner_top_offer_labelled](../models/export/vidoc/description__exp_vidoc__cultural_partner_top_offer_labelled.md), [cultural_partner_top_venue](../models/export/vidoc/description__exp_vidoc__cultural_partner_top_venue.md), [cultural_partner_top_venue_labelled](../models/export/vidoc/description__exp_vidoc__cultural_partner_top_venue_labelled.md) | – | – |

### Lot 2.1: diversity and credit use at expiration

The first lot 2 indicators are sent in the `diversity` table. VIDOC validated them in dev and staging, so prod sends them too. Dev and staging get all the columns of the exported tables, prod only the validated ones (`VIDOC_MODELS` in the `export_vidoc` DAG).

| Sheet | Indicator | Columns of `diversity` | Definition |
|---|---|---|---|
| FI2.3 | Average number of distinct venues booked at expiration | `total_distinct_venue_booked_at_expiration`, `total_expired_deposit_beneficiaries` | [Distinct venues booked](../kpis/diversity/distinct_venues_booked.md) |
| FI2.4 | Share of young people who booked in at least N categories (1 to 5) | `total_1plus_category_booked_beneficiaries` … `total_5plus_category_booked_beneficiaries`, `total_expired_deposit_beneficiaries` | [Diversity depth](../kpis/diversity/diversity_category_depth.md) |
| FI3.1 | Young people by share of credit spent | `total_spent_share_0_beneficiaries`, then `_0_10` … `_80_90`, `_90_100` (10-point steps) | [Spent share distribution](../kpis/usage/credit_spent_share_distribution.md) |
| FI3.2 | Average amount granted, spent, and spending rate | `total_deposit_amount_at_expiration`, `total_actual_amount_spent_at_expiration`, `total_expired_deposit_beneficiaries` | [Credit amounts at expiration](../kpis/usage/credit_amount_at_expiration.md) |

Counts of young people are perturbed (cell key method) and must be summed before dividing. Amounts and the number of venues are not perturbed: they are empty on rows with fewer than 5 young people before perturbation, so averages must leave those rows out of the numerator **and** the denominator.

### Lot 2.2: usages and cultural partners

The lot 2.2 tables are sent to the dev, staging and prod buckets (prod: the columns listed in `export_vidoc.py`). Partners are counted as **active** (a bookable offer in the last 365 days) and as **cumulative activated** (at least one bookable offer since the start). No partner amounts: revenue and reimbursements are under the business secret.

| Sheet | Indicator | Table and columns | Definition |
|---|---|---|---|
| FI3.3 | Bookings and spending by category, in volume and value, by territory of residence of the young people | `beneficiary_booking`: `total_used_bookings`, `total_used_amount` by department, `is_in_qpv`, `macro_density_label` and `offer_category_id` (fine cells: sum them for every total) | [Individual bookings by beneficiary territory](../kpis/usage/individual_bookings_beneficiary_territory.md) |
| FI4.2 | Cultural partners by channel (at least one channel, individual, collective) | `cultural_partner`: `total_active_partners_*`, `total_cumulative_activated_partners_*` | [Active cultural partners](../kpis/partners/active_cultural_partners.md) |
| FI4.3 | Cultural partners by type and label | `cultural_partner_by_type`: `total_active_partners_*`, `total_cumulative_activated_partners_*` for one `partner_type`; labels are the `tag_*` types (Art et Essai cinemas, LIR bookshops, labelled performing arts venues, Musées de France), as in external reporting | [Partners by type](../kpis/partners/active_cultural_partners_by_type.md) |
| – | List of the partners active in the current month, with their type, labels and channel | `cultural_partner_list` | [Partner list](../models/export/vidoc/description__exp_vidoc_cultural_partner_list.md) |

### Open data

Most of these tables also have an open data resource on [data.gouv.fr](../data_gouv/index.md) (see the table above). Both exports read the same perturbed base (`exp_base__*`), so the open data figures are the VIDOC figures. The data.gouv.fr resources hold the indicators of the observatory pages: base cells for beneficiaries, coverage and diversity, sums by department for the others, and closed months (closed school years for schools).

### Data protection

Every table is counted on one geography: where the young person lives, where the school is, or where the cultural partner (venue) is. The exported tables never count bookings or amounts at the venue location: individual bookings are counted where the young person lives, collective bookings where the school is. Bookings and amounts at the venue location are partner revenue, under the business secret, and are not exported.

Table names start with their geography: `beneficiary_` (residence of the young people), `cultural_partner_` (venue location), `institution_` (school location). Lot 1 tables (`beneficiary`, `*_coverage`, `diversity*`) keep their published names.

The export base follows the same names: the collective tables read `exp_base__institution_activity`, `exp_base__institution_booking_collective` (`_by_domain`, `_by_format`) and `exp_base__cultural_partner_offer_collective`.

| Tables | Exported | Geography | Protection |
|---|---|---|---|
| `beneficiary`, `beneficiary_coverage`, `population_coverage`, `diversity`, `diversity_by_category` | Yes | Young person's residence | Counts of young people perturbed (cell key method) |
| `beneficiary_booking` | Yes | Young person's residence | Low count rule (5 bookers): spending of the young people, not partner revenue |
| `cultural_partner`, `cultural_partner_by_type`, `cultural_partner_list` | Yes | Venue location | None: counts and lists of partners are public, no amounts |
| `institution_booking_collective`, `institution_booking_collective_by_domain`, `institution_booking_collective_by_format`, `institution_activity`, `student_coverage` | No | School location | None (public money), as in external reporting |
| `cultural_partner_offer_collective` | No | Venue location | None: counts of offers, no amounts |
| `cultural_partner_booking_individual`, `cultural_partner_booking_collective` | No | Venue location | Business secret: fewer than 3 partners, or one partner above 85% of the revenue (`venue_secret_levels`) |
| `cultural_partner_top_venue`, `cultural_partner_top_venue_labelled`, `cultural_partner_top_offer`, `cultural_partner_top_offer_labelled`, `cultural_partner_top_offer_category` | No | Venue location | Amounts per venue or offer: business secret, to be decided before any export |

See [Statistical confidentiality](../references/statistical_confidentiality.md).
