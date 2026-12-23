---
title: Book bookings by ISBN (export base)
description: Description of the `exp_base__beneficiary_booking_by_isbn` table, the used book bookings by quarter and ISBN.
---

{% docs description__exp_base__beneficiary_booking_by_isbn %}

# Table: Book bookings by ISBN (export base)

The `exp_base__beneficiary_booking_by_isbn` table holds the used individual bookings of the category `LIVRE`, by quarter of use and ISBN, for France as a whole. It is internal: it has every ISBN, small counts included.

{% enddocs %}

{% docs column__exp_base__beneficiary_booking_by_isbn__isbn %}
Valid ISBN-13 of the book, 13 digits without dashes (prefix 978, or 979 except 979-0, and valid check digit). It is the current product code of the booked offer. Each edition of a book has its own ISBN.
{% enddocs %}

{% docs column__exp_base__beneficiary_booking_by_isbn__total_bookers %}
Number of distinct beneficiaries who used a booking of the book in the quarter. Not additive across quarters or books. Used for the low count rule, never published.
{% enddocs %}

## Table description

**Grain**: `partition_quarter`, `isbn`. Closed quarters only, from January 2022.

Same bookings as [exp_base__beneficiary_booking](description__exp_base__beneficiary_booking.md) for `LIVRE`: used bookings of the users in `mrt_global__user_beneficiary`, on the date of use. The test `assert_exp_base_booking_by_isbn_reconciles` compares both totals for each quarter.

Bookings without a valid ISBN-13 are left out (macro `is_valid_isbn13`), 2% of the book bookings in 2022 and under 1% since 2025:

- no code at all, more than nine out of ten: offers typed by hand without an EAN, library and digital subscriptions, book festivals;
- another code: EAN of a product that is not a book, ISBN-10, sheet music (ISMN, 979-0), wrong check digit.

Read by [exp_data_gouv__beneficiary_booking_by_isbn](../data_gouv/description__exp_data_gouv__beneficiary_booking_by_isbn.md).

{% docs table__exp_base__beneficiary_booking_by_isbn %}{% enddocs %}
