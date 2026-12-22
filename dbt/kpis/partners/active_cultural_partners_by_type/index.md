## Number of active and activated cultural partners by type

### Definition

Same definitions as [active cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners/index.md) and [activated cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/activated_cultural_partners/index.md), restricted to the partners of one **partner type** (cinemas, bookshops, live shows, museums, festivals, ...).

Available columns: active partners `total_active_partners_{global, individual, collective, dual_part, individual_only, collective_only}` and cumulative activated partners `total_cumulative_activated_partners_{global, individual, collective, dual_part, individual_only, collective_only}`, the same columns as the table without types.

Types and labels are defined in the `get_partner_types` macro, from the venue type and venue tags. Label rows (`tag_*`: art et essai cinemas, LIR bookshops, labelled live shows, labelled museums) are subsets of a type.

### Published in

**VIDOC** (ministry dashboard):

[exp_vidoc_cultural_partner_activity_by_type](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_activity_by_type/index.md). `total_active_partners_individual` is the same KPI as `external_reporting__cultural_partner` (`nombre_de_partenaire_actif_individuel_<type>`).

**[data.gouv.fr](https://pass-culture.github.io/data-gcp/dbt/data_gouv/index.md)** (open data): [`cultural_partner_activity_by_type`](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__cultural_partner_activity_by_type/index.md) (active partners only, no label rows, by department, from June 2023)

**[Observatory](https://pass-culture.github.io/data-gcp/dbt/observatory/index.md)** (public website): [`cultural_partner_activity_by_type`](https://pass-culture.github.io/data-gcp/dbt/models/export/observatory/description__exp_observatory__cultural_partner_activity_by_type/index.md) (8 largest types, active partners only)

### Calculation

Filter on **one** type, then sum over the geography.

```
SELECT
    partition_month,
    partner_type,
    SUM(total_active_partners_global) AS active_partners,
    SUM(total_cumulative_activated_partners_global) AS activated_partners
FROM `cultural_partner_by_type`
GROUP BY partition_month, partner_type
ORDER BY partition_month, partner_type
```

> **Never sum over `partner_type`.** A partner can belong to several types: `Festival` venues are in both `musique_live` and `festival`, a venue tagged "Cinéma d'art et d'essai" is in `cinemas` and in the type of its venue, and `tag_*` rows are subsets of a type. Partners whose type is not listed are in no type. Take totals from [exp_vidoc_cultural_partner_activity](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_activity/index.md).

### Available dimensions

| Dimension     | Column                                               | Description                                                                                                   |
| ------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| Month         | `partition_month`                                    | Observation month                                                                                             |
| Partner type  | `partner_type`                                       | Type or label group from `get_partner_types` (e.g. `cinemas`, `tag_librairies_lir`), not the venue type label |
| Department    | `partner_department_code`, `partner_department_name` | Department of the venue                                                                                       |
| Region        | `partner_region_code`, `partner_region_name`         | Region of the venue                                                                                           |
| QPV           | `partner_is_in_qpv`                                  | Venue in a priority neighbourhood (QPV); NULL when the venue is not geocoded                                  |
| Urban / rural | `partner_macro_density_label`                        | Density of the municipality of the venue (`urbain`, `rural`, `non localisé`)                                  |
| Density       | `partner_micro_density_label`                        | INSEE municipal density grid of the municipality of the venue (7 levels, `non localisé`)                      |

### Notes and caveats

- The partner type and the location (with QPV and density) are the **current** ones, applied to all past months.
- Same months, same `-1` region handling and same data protection status (not perturbed, no secrecy) as [active cultural partners](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners/index.md).
