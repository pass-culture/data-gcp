---
title: "Most booked books by quarter (data.gouv.fr)"
description: Description of the `exp_data_gouv__beneficiary_booking_by_isbn` table, prepared for data.gouv.fr.
---

{% docs description__exp_data_gouv__beneficiary_booking_by_isbn %}

# Table: Most booked books by quarter (data.gouv.fr)

The `exp_data_gouv__beneficiary_booking_by_isbn` table gives the 5,000 most booked books of each quarter (ISBN), with their number of used individual bookings, for France as a whole.

{% enddocs %}

{% docs column__exp_data_gouv__beneficiary_booking_by_isbn__booking_rank %}
Rank of the book in the quarter by number of used bookings, 1 for the most booked. Books with the same number of bookings share the same rank.
{% enddocs %}

## Table description

Resource `beneficiary_booking_by_isbn` of data.gouv.fr, read from [exp_base__beneficiary_booking_by_isbn](../export_base/description__exp_base__beneficiary_booking_by_isbn.md). Closed quarters only, from January 2022.

**Grain**: `partition_quarter`, `isbn`.

Only the top 5,000 of each quarter is published (more rows when books tie on the last rank): about 70% of the bookings with a valid ISBN. The full list has about 100,000 ISBN a quarter, two thirds of them under 5 bookings. A book with fewer than 5 distinct bookers in the quarter would be left out (low count rule); in practice the last books of the top have more than 20.

KPI definition: [Individual bookings by category](../../../kpis/usage/individual_bookings_beneficiary_territory.md).

{% docs table__exp_data_gouv__beneficiary_booking_by_isbn %}{% enddocs %}
