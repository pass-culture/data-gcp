---
title: Population of the coverage rates (export base)
description: Description of the `exp_base__population_coverage` table, the INSEE population estimation used as denominator of the coverage rates, kept apart from the published counts.
---

{% docs description__exp_base__population_coverage %}

# Table: Population of the coverage rates (export base)

The `exp_base__population_coverage` table holds the monthly INSEE population estimation by department, birth month and milestone age: the denominator of the coverage rates whose numerator is [exp_base__beneficiary_coverage](description__exp_base__beneficiary_coverage.md).

{% enddocs %}

## Table description

**Grain**: `partition_month`, `birth_month`, `milestone_age`, `department_name`. Milestone ages 16 to 19, as the numerator.

- **Source**: the population estimation of the [data-insee-population](https://github.com/pass-culture/data-insee-population/) project, through `metrics_population__coverage`. Public estimates, not data about pass Culture users: no perturbation.
- **Not our source**: the table stays apart from the published counts. [exp_vidoc_population__coverage](../vidoc/description__exp_vidoc_population__coverage.md) sends it to VIDOC; data.gouv.fr publishes the numerator only, and other exports may only publish rates computed from it.

{% docs table__exp_base__population_coverage %}{% enddocs %}
