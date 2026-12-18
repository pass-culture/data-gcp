---
title: "Individual bookings by territory of residence (data.gouv.fr)"
description: Description of the `exp_data_gouv__beneficiary_booking` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__beneficiary_booking %}

# Table: Individual bookings by territory of residence (data.gouv.fr)

The `exp_data_gouv__beneficiary_booking` table gives the used individual bookings and the amounts spent by the young people, by month of use, territory of residence and offer category.

{% enddocs %}

## Table description

Resource `beneficiary_booking` of data.gouv.fr, read from [exp_base__beneficiary_booking](../export_base/description__exp_base__beneficiary_booking.md). Cells under the low count rule are kept with `is_low_count` true and empty figures. Closed months only, from January 2022.

**Grain**: `partition_month`, `department_name`, `is_in_qpv`, `macro_density_label`, `micro_density_label`, `offer_category_id`.

KPI definition: [Individual bookings by category](../../../kpis/usage/individual_bookings_beneficiary_territory.md).

{% docs table__exp_data_gouv__beneficiary_booking %}{% enddocs %}
