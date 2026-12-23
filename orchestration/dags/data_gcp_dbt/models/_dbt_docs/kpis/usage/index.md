---
title: "KPIs: Usage"
description: "Use of the individual credit by young people: amounts granted and spent at expiration, and bookings by territory of residence and category."
---

## Usage

Use of the individual credit by young people: amounts granted and spent at expiration, and bookings by territory of residence and category.

**Data protection**: Counts are perturbed (cell key method); amounts at expiration are hidden when fewer than 5 beneficiaries are in the row. Bookings by territory of residence are not perturbed but hidden on every month when fewer than 5 beneficiaries account for them (20 for the category breakdown), as in external reporting. See [Statistical confidentiality](../../references/statistical_confidentiality.md).

| KPI | Definition | VIDOC table(s) | data.gouv.fr | Observatory | Tracking |
|-----|-----------|-----------------|--------------|-------------|----------|
| [Amount granted, spent and spending rate](credit_amount_at_expiration.md) | Average amount granted and spent per beneficiary, and share of credit spent, at expiration | `exp_vidoc_diversity` | `diversity` | `diversity_amount` | Monthly |
| [Distribution by share of credit spent](credit_spent_share_distribution.md) | Beneficiaries by bucket of share of credit spent at expiration | `exp_vidoc_diversity` | – | – | Monthly |
| [Individual bookings by category and beneficiary territory](individual_bookings_beneficiary_territory.md) | Used individual bookings and amount spent by young people, by department of residence, QPV, urban / rural and category | `exp_vidoc_beneficiary_booking` | `beneficiary_booking`, `beneficiary_booking_by_isbn` | `beneficiary_booking` | Monthly |
