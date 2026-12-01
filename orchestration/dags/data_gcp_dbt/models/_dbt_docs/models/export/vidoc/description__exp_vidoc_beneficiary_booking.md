---
title: Individual booking metrics by beneficiary territory for vidoc export
description: Key indicators from the `exp_vidoc_beneficiary_booking` model.
---

{% docs description__exp_vidoc_beneficiary_booking %}

The `exp_vidoc_beneficiary_booking` model provides the used individual bookings and the amounts spent by young people, by month of use, offer category and cell of residence of the beneficiary (department, QPV, urban / rural).
It is designed to be exported to the ministry for vidoc visualisation.
It reads [exp_base__booking_beneficiary](../export_base/description__exp_base__booking_beneficiary.md), where the low count rule is applied.

{% enddocs %}

## Table Description

**Grain**: `partition_month`, `department_name`, `is_in_qpv`, `macro_density_label`, `offer_category_id`.

- One row per month, cell (department × QPV × urban / rural) and category. There is no total row: regions, France, all categories and all QPV / density values are **sums of the rows**, equal to the totals of external reporting.
- `is_in_qpv` is NULL when the QPV pair of a small cell is merged (both QPV values together, about 0.01% of the bookings): count it in neither QPV nor non-QPV.
- The territory is the **current** address of the beneficiary. Beneficiaries without a located address have no department code: they count in France only.
- When `is_low_count` is TRUE, both figures are NULL on every month (rules in the base): sums leave them out (about 0.006% of the bookings and amounts since 2022).
- Months from January 2022 to the month before the run date; rows only for cells with at least one used booking.

{% docs table__exp_vidoc__beneficiary_booking %}{% enddocs %}
