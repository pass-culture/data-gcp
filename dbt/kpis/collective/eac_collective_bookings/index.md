## Number and amount of confirmed collective (EAC) bookings

### Definition

Collective bookings are made by schools (EPLE) on the pass Culture EAC share for a class, on a bookable collective offer of a cultural partner. A booking is counted when it is **confirmed**: status confirmed, used, pending reimbursement or reimbursed (pre-reservations not yet confirmed by the school and cancelled bookings are excluded).

- **Bookings (`total_collective_bookings`)**: number of confirmed collective bookings.
- **Amount (`total_collective_amount_spent`)**: booking amount, in euros, charged to the school's EAC credit.
- **Actions (`total_actions`, `total_action_amount`, school table only)**: the same confirmed bookings and amounts, counted in the month of their action (event date).

For bookings and amounts, a booking is counted in the month it was **created**, within its scholar year (September to August). A booking created **before its scholar year starts** (e.g. in June for an action in the next school year) is counted in the **first month of that scholar year (September)**.

Same values as the external reporting KPIs `total_reservations_collectives_etablissements` / `total_montant_engage_etablissements` (school geography) and `total_reservations_collectives` / `total_montant_engage` (cultural partner geography).

### Published in

**VIDOC** (ministry dashboard):

Two geographies are available; **the school geography is the vidoc default**.

- [exp_vidoc\_\_institution_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_institution_booking_collective/index.md): by **school** department (where pupils are), consistent with the domain and format splits; no statistical secret.
- [exp_vidoc\_\_cultural_partner_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_cultural_partner_booking_collective/index.md): by **cultural partner (venue)** department, under the statistical secret.

National totals are the same on both sides (except the venue departments masked by the secret).

**[data.gouv.fr](https://pass-culture.github.io/data-gcp/dbt/data_gouv/index.md)** (open data): [`institution_booking_collective`](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__institution_booking_collective/index.md), [`cultural_partner_booking_collective`](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__cultural_partner_booking_collective/index.md) (by school department for closed school years, then by venue territory)

**[Observatory](https://pass-culture.github.io/data-gcp/dbt/observatory/index.md)** (public website): [`institution_activity`](https://pass-culture.github.io/data-gcp/dbt/models/export/observatory/description__exp_observatory__institution_activity/index.md), [`cultural_partner_booking`](https://pass-culture.github.io/data-gcp/dbt/models/export/observatory/description__exp_observatory__cultural_partner_booking/index.md) (by school territory, then by venue territory)

### Calculation

All columns are monthly flows: sum the months of the scholar year (or up to the selected month for a year-to-date value).

```
SELECT
    scholar_year,
    institution_region_code,
    institution_region_name,
    SUM(total_collective_bookings) AS collective_bookings,
    SUM(total_collective_amount_spent) AS collective_amount,
    SAFE_DIVIDE(SUM(total_collective_amount_spent), SUM(total_collective_bookings)) AS average_booking_amount
FROM `institution_booking_collective`
WHERE scholar_year = '2025-2026'
GROUP BY scholar_year, institution_region_code, institution_region_name
```

Scholar year 2025-2026 (national): 99,019 bookings, 37.6 M€ (2024-2025: 166,522 bookings, 87.1 M€).

### Available dimensions

| Dimension    | Column                                                                                      | Description                                                  |
| ------------ | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| Month        | `partition_month`                                                                           | Creation month of the booking, clamped into its scholar year |
| Scholar year | `scholar_year`                                                                              | September to August                                          |
| Department   | `institution_department_code`, `institution_department_name` (`venue_*` in the venue table) | Department of the school (or of the cultural partner)        |
| Region       | `institution_region_code`, `institution_region_name` (`venue_*` in the venue table)         | Region of the school (or of the cultural partner)            |
| Academy      | `institution_academy_name`                                                                  | Academy of the school (school table only)                    |

### Temporal tracking

**Monthly**, within the scholar year, from January 2022 to the last complete month. September includes all bookings created before the scholar year.

### Data protection

Bookings are not counts of people: no cell key perturbation.

- **School geography**: no secret (public money spent by schools).
- **Venue geography**: amounts by venue territory are the collective revenue of the partners located there, under the statistical secret of businesses applied once in [exp_base\_\_cultural_partner_booking_collective](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__cultural_partner_booking_collective/index.md): a territory secret at the last complete month (individual or collective side, 6 or 48 month window) has `is_statistic_secret` TRUE and NULL figures on every month. Every level (department, region, METRO / DROM / COM, France) is published on its own rows: never sum departments.
