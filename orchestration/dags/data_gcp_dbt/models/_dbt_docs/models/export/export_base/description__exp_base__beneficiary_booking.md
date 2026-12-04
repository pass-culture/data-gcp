---
title: Individual bookings by beneficiary territory (export base)
description: Description of the `exp_base__beneficiary_booking` table, the base of the beneficiary-side booking exports, under the low count rule.
---

{% docs description__exp_base__beneficiary_booking %}

# Table: Individual bookings by beneficiary territory (export base)

The `exp_base__beneficiary_booking` table holds the used individual bookings and the amounts spent by young people, by month of use, offer category and **cell of residence**: department, QPV and density of the municipality. It is the single place where the low count rule of these figures is applied.

{% enddocs %}

{% docs column__exp_base__beneficiary_booking__is_low_count %}
True when the row is masked by the low count rule: 1 to 4 beneficiaries booked in the category in the cell since 2022, and external reporting does not give the total of its density area. `total_used_bookings` and `total_used_amount` are then NULL on every month.
{% enddocs %}

## Table description

**Grain**: `partition_month`, `department_name`, `is_in_qpv`, `macro_density_label`, `micro_density_label`, `offer_category_id`.

Only the **fine cells** are published: department × QPV (`is_in_qpv`) × density (`micro_density_label`: 7 levels of the INSEE grid, `non localisé`; `macro_density_label`, `urbain` / `rural`, implied by it) × category. There is no total row (no all-categories row, no region or France): the tools sum the cells.

Bookings and amounts are not counts of people and cannot be perturbed. They follow the **low count rule** of external reporting, on the distinct beneficiaries who booked in the category since 2022 (sum of the new category bookers of `metrics_beneficiary__first_booking`, which add up across cells). A cell with 1 to 4 bookers is:

- **merged** with the other cell of its QPV pair (`is_in_qpv` NULL) when external reporting gives the total of its department × density area, that is when none of the municipalities of the area is masked (density is a property of the municipality). Otherwise the area total minus the other cell would give it. The merged pair then has at least 5 bookers. About 0.2% of the bookings;
- **masked** otherwise (`is_low_count`): NULL on every month, about 0.01% of the bookings and 0.015% of the amounts since 2022, more for rare categories (CARTE_JEUNES 7%, MEDIA 2% of the bookings nationally).

External reporting reads its France, region and department totals from these rows (`external_reporting__beneficiary_booking`, masked cells left out): both tools publish the **same numbers**, and no masked cell is a published total minus the visible ones.

Same sources as external reporting (`external_reporting__beneficiary_booking`): current address of the beneficiary (`mrt_global__user_beneficiary`, which also gives QPV and density), bookings of users missing from it (deleted, suspended, GRANT_FREE) left out, categories of `get_categories()`, months from January 2022 to the month before the run date, rows only for cells with at least one used booking. Departments missing from the `region_department` referential (overseas collectivities, beneficiaries without a located address) have no code nor territory group; their region is the one of the metrics (`Collectivités d'outre-mer`, `non localisé`).

Read by [exp_vidoc_beneficiary_booking](../vidoc/description__exp_vidoc_beneficiary_booking.md). See [Statistical confidentiality](../../../references/statistical_confidentiality.md).

{% docs table__exp_base__beneficiary_booking %}{% enddocs %}
