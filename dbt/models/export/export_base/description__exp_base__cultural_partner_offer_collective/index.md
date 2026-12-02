# Table: Bookable collective offers by venue territory (export base)

The `exp_base__cultural_partner_offer_collective` table holds the bookable (non template) collective offers created and pre-booked, and the partners with a first bookable offer, by month, scholar year and **venue** territory. It is the single source of these figures for every export.

## Table description

- **No statistical secret**: offer and partner counts, not revenue, as in external reporting.
- **Read by** [exp_vidoc\_\_cultural_partner_offer_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_offer_collective/index.md) (`select` of its columns); data.gouv.fr and the institutional site will read it too.

Grain, sources and rules: see [exp_vidoc\_\_cultural_partner_offer_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_offer_collective/index.md).

| name                                         | data_type | description                                                                                                                                                                                                                          |
| -------------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| partition_month                              |           | Indicates the first day of the month the KPI refers to.                                                                                                                                                                              |
| scholar_year                                 |           | Scholar year (September to August) the `partition_month` belongs to.                                                                                                                                                                 |
| venue_region_name                            |           | Region name where the venue is located.                                                                                                                                                                                              |
| venue_region_code                            |           | Region code where the venue is located.                                                                                                                                                                                              |
| venue_department_name                        |           | Department name where of the venue.                                                                                                                                                                                                  |
| venue_department_code                        |           | Department code of the venue.                                                                                                                                                                                                        |
| total_created_bookable_collective_offers     |           | Number of bookable (non template) collective offers created in the month. An offer belongs to the scholar year of its action (stock beginning date); an offer created before that scholar year starts is counted in its first month. |
| total_prereserved_bookable_collective_offers |           | Number of the bookable collective offers created in the month that have at least one non-cancelled booking.                                                                                                                          |
| new_bookable_offer_partners                  |           | Number of cultural partners (venues) whose first bookable collective offer of the scholar year is created in the month. Summed over months, it gives the number of distinct partners.                                                |
