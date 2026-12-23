-- data.gouv.fr most booked books by quarter: the top_books ISBN with the most used
-- bookings of each closed quarter, France as a whole. Ties on the last rank are all
-- kept, so a quarter can have a few more rows. The long tail (two thirds of the rows
-- under 5 bookings) is not published; min_bookers is the low count rule of the exports
{% set top_books = 5000 %}
{% set min_bookers = 5 %}

with
    ranked as (
        select
            partition_quarter,
            isbn,
            total_used_bookings,
            total_bookers,
            rank() over (
                partition by partition_quarter order by total_used_bookings desc
            ) as booking_rank
        from {{ ref("exp_base__beneficiary_booking_by_isbn") }}
        where {{ data_gouv_month_filter("partition_quarter", "2022-01-01") }}
    )

select partition_quarter, booking_rank, isbn, total_used_bookings
from ranked
where booking_rank <= {{ top_books }} and total_bookers >= {{ min_bookers }}
