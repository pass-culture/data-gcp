---
title: "Credit granted and spent at expiration (data.gouv.fr)"
description: Description of the `exp_data_gouv__diversity_amount` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__diversity_amount %}

# Table: Credit granted and spent at expiration (data.gouv.fr)

The `exp_data_gouv__diversity_amount` table gives the credit granted to the young people whose credit expired in the month and the amount they spent, by department of residence.

{% enddocs %}

## Table description

Resource `diversity_amount` of data.gouv.fr, read from [exp_base__diversity](../export_base/description__exp_base__diversity.md). It is apart from [exp_data_gouv__diversity](description__exp_data_gouv__diversity.md), which is split by QPV and density: the amounts are exact, and next to the perturbed counts of small cells they would give the real counts. The base cells under 5 young people have no amount: divide the amounts by `total_beneficiaries_with_amount` to get the averages of the observatory pages. Closed months only, from May 2023.

**Grain**: `deposit_expiration_month`, `department_name`.

KPI definition: [Amount granted and spent](../../../kpis/usage/credit_amount_at_expiration.md).

{% docs table__exp_data_gouv__diversity_amount %}{% enddocs %}
