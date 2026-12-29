{#
    Used individual book bookings (category LIVRE) by quarter of use and ISBN,
    France as a whole. Same bookings as exp_base__beneficiary_booking: used,
    of users known in mrt_global__user_beneficiary, counted on the date of use.

    Only valid ISBN-13 are kept (is_valid_isbn13): bookings without a code
    (library or digital subscriptions, festivals, offers typed by hand) or with
    another code (ISBN-10, EAN of a non-book product, ISMN) are left out, about
    1 to 2% of the book bookings. Closed quarters only.

    Not protected: internal table with every ISBN, small counts included. An
    export must filter on total_bookers.
#}
select
    b.isbn,
    date_trunc(date(b.booking_used_date), quarter) as partition_quarter,
    count(*) as total_used_bookings,
    count(distinct b.user_id) as total_bookers
from {{ ref("mrt_global__booking") }} as b
inner join {{ ref("mrt_global__user_beneficiary") }} as u on b.user_id = u.user_id
where
    b.booking_is_used
    and b.offer_category_id = 'LIVRE'
    and date(b.booking_used_date) >= date('{{ var("EXPORT_START_DATE") }}')
    and date(b.booking_used_date) < date_trunc(date('{{ ds() }}'), quarter)
    and {{ is_valid_isbn13("b.isbn") }}
group by partition_quarter, b.isbn
