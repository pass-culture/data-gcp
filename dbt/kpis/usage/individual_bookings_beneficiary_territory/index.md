## Used individual bookings and amount spent by category and beneficiary territory

### Definition

Number of used individual bookings made by beneficiaries (`total_used_bookings`) and amount they spent from their pass Culture credit (`total_used_amount`, in euros), by month of use, territory of **residence of the young person** (department, QPV, density) and offer category. Categories are as declared by the cultural partner when creating the offer.

Unlike the [venue territory KPIs](https://pass-culture.github.io/data-gcp/dbt/kpis/partners/individual_bookings_venue_territory/index.md), bookings are counted when used, whether or not they are already in a payment batch.

### Published in

**VIDOC** (ministry dashboard):

[exp_vidoc_beneficiary_booking](https://pass-culture.github.io/data-gcp/dbt/models/export/vidoc/description__exp_vidoc_beneficiary_booking/index.md)

**[data.gouv.fr](https://pass-culture.github.io/data-gcp/dbt/data_gouv/index.md)** (open data): [`beneficiary_booking`](https://pass-culture.github.io/data-gcp/dbt/models/export/data_gouv/description__exp_data_gouv__beneficiary_booking/index.md) (number of bookings by department and category, no amounts, no QPV nor density split)

**[Observatory](https://pass-culture.github.io/data-gcp/dbt/observatory/index.md)** (public website): [`beneficiary_booking`](https://pass-culture.github.io/data-gcp/dbt/models/export/observatory/description__exp_observatory__beneficiary_booking/index.md) (number of bookings since January 2022, no amounts)

### Calculation

Each row is a fine cell: department × QPV × density (7 levels) × category. There is no total row: sum the rows for a region, France, all categories or all QPV / density values. The sums equal the totals of external reporting, which reads the same rows. Masked rows are NULL and left out of the sums (about 0.01% of the bookings and 0.015% of the amounts since 2022). Rows with `is_in_qpv` NULL merge the two QPV values of a small cell (about 0.2% of the bookings): leave them out of a QPV / non-QPV comparison.

```
WITH by_category AS (
    SELECT
        partition_month,
        is_in_qpv,
        offer_category_id,
        SUM(total_used_bookings) AS used_bookings,
        SUM(total_used_amount) AS amount_spent
    FROM `beneficiary_booking`
    GROUP BY partition_month, is_in_qpv, offer_category_id
)

SELECT
    *,
    SAFE_DIVIDE(
        used_bookings,
        SUM(used_bookings) OVER (PARTITION BY partition_month, is_in_qpv)
    ) AS category_share
FROM by_category
ORDER BY partition_month, is_in_qpv, used_bookings DESC
```

### Available dimensions

| Dimension       | Column                               | Description                                                                              |
| --------------- | ------------------------------------ | ---------------------------------------------------------------------------------------- |
| Month of use    | `partition_month`                    | Month when the booking was used                                                          |
| Department      | `department_code`, `department_name` | Department of residence of the beneficiary                                               |
| Region          | `region_code`, `region_name`         | Region of residence (no code for overseas collectivities)                                |
| Territory group | `territory_group`                    | METRO, DROM or COM                                                                       |
| QPV             | `is_in_qpv`                          | Beneficiary living in a priority neighbourhood (QPV); NULL when both values are merged   |
| Urban / rural   | `macro_density_label`                | Density of the municipality of residence (`urbain`, `rural`, `non localisé`)             |
| Density         | `micro_density_label`                | INSEE municipal density grid of the municipality of residence (7 levels, `non localisé`) |
| Category        | `offer_category_id`                  | Offer category                                                                           |

### Temporal tracking

**Monthly.** Months from January 2022 to the month before the run date, as in external reporting. Monthly flows: sum the months for a period.

### Data protection

Low count rule, applied once in [exp_base\_\_beneficiary_booking](https://pass-culture.github.io/data-gcp/dbt/models/export/export_base/description__exp_base__beneficiary_booking/index.md). Values are not perturbed. A cell where fewer than 5 distinct beneficiaries booked in the category since 2022 is merged with the other QPV value of its density area when external reporting gives the total of that area (no masked municipality), and NULL on every month (`is_low_count` TRUE) otherwise. External reporting sums these rows for France, the regions and the departments, so a masked cell cannot be recovered by subtraction.

### Notes and caveats

- The territory is the **current** address of the beneficiary, not his address at booking date: a young person who moved has all his past bookings in his new department.
- Bookings of users no longer known as beneficiaries (deleted, suspended, GRANT_FREE accounts: about 0.2% of the used bookings) have no residence and are left out, national total included. Beneficiaries without a located address have no department code: they count in France only.
- Category rows cover the external reporting categories (`get_categories()`); marginal categories are kept as is (`MEDIA`, `CARTE_JEUNES`: about 1,000-1,500 bookings a year each; `LIVRE` and `CINEMA` make up 85% of the bookings).
- Amounts are booking amounts paid with the credit: this is the young people's spending, not the partners' revenue.
