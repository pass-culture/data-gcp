---
title: Cultural partner metrics for vidoc export
description: Key indicators from the `exp_vidoc_cultural_partner_activity` model.
---

{% docs description__exp_vidoc_cultural_partner_activity %}

The `exp_vidoc_cultural_partner_activity` model provides the monthly number of active and cumulatively activated cultural partners (venues), by channel (individual, collective, both).
It is designed to be exported to the ministry for vidoc visualisation. It sums the cells of [exp_base__cultural_partner_activity](../export_base/description__exp_base__cultural_partner_activity.md), as `external_reporting__cultural_partner`.

{% enddocs %}

## Table Description

Each row represents the cultural partner indicators for a month and a partner department (the venue's current location).

**Grain**: `partition_month`, `partner_region_code`, `partner_department_code`, `partner_is_in_qpv`, `partner_macro_density_label`, `partner_micro_density_label`.

- QPV and density of the venue's current address (NULL QPV: venue not geocoded). Sum the rows over them for a department total.

- Each partner is counted once per row, so this table can be summed over departments and regions. Use it for totals, never `exp_vidoc_cultural_partner_activity_by_type`.
- Channel split: `individual = individual_only + dual_part`, `collective = collective_only + dual_part`, `global = individual_only + collective_only + dual_part` (also for the cumulative columns).
- All months from `2022-01` are present, as in external_reporting. The bookable offer history starts on 2022-06-10: months before 2022-06 are zero and the 365-day window is truncated until 2023-05. The current month is computed up to today and changes until the month is closed.
- Overseas collectivities outside any region (Saint-Pierre-et-Miquelon `975`, Saint-Martin `978`, Nouvelle-Calédonie `988`) and non-located partners (`980`) have `partner_region_code = '-1'`: they are counted in the national total but in no region.
- Counts are out of scope of the statistical secret, which protects economic values of a business (revenue, amounts), not counts of establishments; partner lists are public.

{% docs table__exp_vidoc__cultural_partner_activity %}{% enddocs %}
