---
title: Diversity at credit expiration (data.gouv.fr)
description: Description of the `exp_data_gouv__diversity` table, published on data.gouv.fr.
---

{% docs description__exp_data_gouv__diversity %}

# Table: Diversity at credit expiration (data.gouv.fr)

The `exp_data_gouv__diversity` table counts the beneficiaries whose credit expired in the month, those among them who booked in at least 3 distinct offer categories, and gives the credit they were granted and spent, by department of residence.

{% enddocs %}

## Table description

Published on data.gouv.fr as the `diversity` resource. Schema 2.0.0 removed the QPV and density splits of 1.0.0 and added the amounts: they are exact and, next to the perturbed counts of small cells, they would give the real counts. The base cells under 5 young people have no amount: divide the amounts by `total_beneficiaries_with_amount` to get the averages of the observatory pages. Counts are sums of cells that come from the perturbed base [exp_base__diversity](../export_base/description__exp_base__diversity.md), closed months only, geographic codes formatted as in [exp_data_gouv_beneficiary](description__exp_data_gouv__beneficiary.md).

**Grain**: `deposit_expiration_month`, `department_name`.

KPI definition: [Diversity rate (3+ categories)](../../../kpis/diversity/diversity_3plus_categories.md), [amount granted and spent](../../../kpis/usage/credit_amount_at_expiration.md).

{% docs table__exp_data_gouv__diversity %}{% enddocs %}
