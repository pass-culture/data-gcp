---
title: Individual bookings by beneficiary territory (export base)
description: Description of the `exp_base__booking_beneficiary` table, the base of the beneficiary-side booking exports, under the low count rule.
---

{% docs description__exp_base__booking_beneficiary %}

# Table: Individual bookings by beneficiary territory (export base)

The `exp_base__booking_beneficiary` table holds the used individual bookings and the amounts spent by young people, by month of use, offer category and **cell of residence**: department, QPV and urban / rural area. It is the single place where the low count rule of these figures is applied.

{% enddocs %}

{% docs column__exp_base__booking_beneficiary__is_low_count %}
True when the row is masked by the low count rule: 1 to 4 beneficiaries booked in the category in the cell since 2022, or the cell (department, QPV, urban / rural) has 1 to 19 bookers. `total_used_bookings` and `total_used_amount` are then NULL on every month.
{% enddocs %}

## Table description

**Grain**: `partition_month`, `department_name`, `is_in_qpv`, `macro_density_label`, `offer_category_id`.

Only the **fine cells** are published: department × QPV (`is_in_qpv`) × urban / rural (`macro_density_label`: `urbain`, `rural`, `non localisé`) × category. There is no total row (no all-categories row, no region or France): the tools sum the cells. No total is published, so that a masked cell cannot be recovered by subtraction. Exact totals at every level are in external reporting.

Bookings and amounts are not counts of people and cannot be perturbed. They follow the **low count rule** of external reporting, on the distinct beneficiaries who booked since 2022 (sum of the new bookers of `metrics_booking__individual_bookers`): a row is masked when 1 to 4 beneficiaries booked in the category in the cell, or when the cell has 1 to 19 bookers (no category breakdown for very small cells). Masked rows are NULL on every month, and sums leave them out: about 0.01% of the bookings and amounts since 2022.

Same sources as external reporting (`external_reporting__beneficiary_booking`): current address of the beneficiary (`mrt_global__user_beneficiary`, which also gives QPV and density), bookings of users missing from it (deleted, suspended, GRANT_FREE) left out, categories of `get_categories()`, months from January 2022 to the month before the run date, rows only for cells with at least one used booking. Departments missing from the `region_department` referential (beneficiaries without a located address) have no code, region or territory group: they only count in France.

Read by [exp_vidoc_booking_beneficiary](../vidoc/description__exp_vidoc_booking_beneficiary.md). See [Statistical confidentiality](../../../references/statistical_confidentiality.md).

{% docs table__exp_base__booking_beneficiary %}{% enddocs %}
