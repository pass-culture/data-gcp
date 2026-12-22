# Table: Cultural partners by type (data.gouv.fr)

The `exp_data_gouv__cultural_partner_activity_by_type` table counts the active cultural partners by partner type, by department of the venue.

## Table description

Resource `cultural_partner_activity_by_type` of data.gouv.fr, read from [exp_base\_\_cultural_partner_activity_by_type](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__cultural_partner_activity_by_type/index.md). Same months as [exp_data_gouv\_\_cultural_partner_activity](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__cultural_partner_activity/index.md). The label rows (`tag_*`) are left out. A partner can have several types: never sum over `partner_type`.

**Grain**: `partition_month`, `partner_type`, `department_name`.

KPI definition: [Cultural partners by type](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/active_cultural_partners_by_type/index.md).

| name                         | data_type | description                                                                                                                                                                                                                                                       |
| ---------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| partition_month              | DATE      | Indicates the first day of the month the KPI refers to.                                                                                                                                                                                                           |
| partner_type                 | STRING    | Partner type of the `get_partner_types` macro (e.g. `cinemas`, `librairies`, `tag_librairies_lir`), not the venue type label: a group can gather several venue types, a venue can belong to several groups, and `tag_*` groups are labelled venues within a type. |
| region_code                  | STRING    | Code of the region where the cultural partner is located.                                                                                                                                                                                                         |
| region_name                  | STRING    | Name of the region where the cultural partner is located.                                                                                                                                                                                                         |
| department_code              | STRING    | Code of the department where the cultural partner is located.                                                                                                                                                                                                     |
| department_name              | STRING    | Name of the department where the cultural partner is located.                                                                                                                                                                                                     |
| total_active_partners_global | INT64     | Number of distinct partners (venues) with at least one bookable offer, individual or collective, during the 365 days up to the end of the month (today for the current month).                                                                                    |
