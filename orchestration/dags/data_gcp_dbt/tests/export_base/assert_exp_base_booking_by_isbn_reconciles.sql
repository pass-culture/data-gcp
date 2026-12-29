{{ config(severity="error" if target.name in ["prod", "stg", "prd"] else "warn") }}

{#
    The bookings by ISBN are the book bookings of exp_base__beneficiary_booking,
    minus those without a valid ISBN (2% in 2022, under 1% since 2025). For each
    quarter, their total must be 95 to 100.5% of the published book bookings: less
    means that ISBN are lost upstream, more that bookings are duplicated or that the
    two tables no longer count the same bookings. The margin above 100% covers the
    masked cells and the refresh dates (monthly metrics, daily mart). Returns the
    quarters out of range or missing on one side.
#}
with
    by_isbn as (
        select partition_quarter, sum(total_used_bookings) as total_isbn_bookings
        from {{ ref("exp_base__beneficiary_booking_by_isbn") }}
        group by partition_quarter
    ),

    by_category as (
        select
            date_trunc(partition_month, quarter) as partition_quarter,
            sum(total_used_bookings) as total_book_bookings
        from {{ ref("exp_base__beneficiary_booking") }}
        where
            offer_category_id = 'LIVRE'
            and partition_month < date_trunc(date('{{ ds() }}'), quarter)
        group by partition_quarter
    )

select
    partition_quarter,
    by_isbn.total_isbn_bookings,
    by_category.total_book_bookings,
    safe_divide(
        by_isbn.total_isbn_bookings, by_category.total_book_bookings
    ) as isbn_share
from by_isbn
full outer join by_category using (partition_quarter)
where
    coalesce(
        safe_divide(by_isbn.total_isbn_bookings, by_category.total_book_bookings), 0
    )
    not between 0.95
    and 1.005
