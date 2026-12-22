## Cumulative number of activated cultural partners

### Definition

A cultural partner (venue) is **activated** at a given month if it has **created an offer that has been bookable** (with stock available) for at least one day, individual and/or collective, between the start of the bookable offer history (**2022-06-10**) and the last day of the month. An offer that was created but never bookable does not count.

It is the second step of the partner funnel: **registered** (the venue exists) → **activated** (created an offer that became bookable) → **active** (had a bookable offer in the last 12 months, see [active cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners/index.md)).

The count is cumulative: once activated, a partner stays counted in every following month, even if it is no longer active.

| Column                                                | Partners that have ever had...                                    |
| ----------------------------------------------------- | ----------------------------------------------------------------- |
| `total_cumulative_activated_partners_global`          | a bookable individual **or** collective offer                     |
| `total_cumulative_activated_partners_individual`      | a bookable individual offer                                       |
| `total_cumulative_activated_partners_collective`      | a bookable collective offer                                       |
| `total_cumulative_activated_partners_dual_part`       | both, concurrently or not                                         |
| `total_cumulative_activated_partners_individual_only` | a bookable individual offer and never a bookable collective offer |
| `total_cumulative_activated_partners_collective_only` | a bookable collective offer and never a bookable individual offer |

`global = individual_only + collective_only + dual_part`.

### Published in

**VIDOC** (ministry dashboard):

[exp_vidoc_cultural_partner_activity](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_activity/index.md). Same definitions as `external_reporting__cultural_partner` (`nombre_total_cumule_de_partenaires_actives_*`), which does not publish the global column.

**[data.gouv.fr](https://pass-culture.github.io/data-gcp/dbt/data_gouv/index.md)** (open data): [`cultural_partner_activity`](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__cultural_partner_activity/index.md) (global count only, by department, from June 2023)

**[Observatory](https://pass-culture.github.io/data-gcp/dbt/observatory/index.md)** (public website): [`cultural_partner_activity`](https://pass-culture.github.io/data-gcp/dbt/models/export/observatory/description__exp_observatory__cultural_partner_activity/index.md) (global count only)

### Calculation

```
SELECT
    partition_month,
    SUM(total_cumulative_activated_partners_global) AS activated_partners
FROM `cultural_partner`
GROUP BY partition_month
ORDER BY partition_month
```

### Available dimensions

Same as [active cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners/index.md): `partition_month`, partner department and region.

### Temporal tracking

**Monthly**, cumulative. All months from January 2022 (zero before June 2022, start of the bookable offer history); the current month changes until it is closed.

### Notes and caveats

- "Since inception" means since **2022-06-10** (start of the bookable offer history), not since the launch of pass Culture: a venue whose offers were only bookable before that date is not counted.
- Venues are counted in their **current** department; venues that no longer exist in the applicative database are not counted.
- Same `partner_region_code = '-1'` handling and same data protection status as [active cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners/index.md) (not perturbed, no secrecy).
