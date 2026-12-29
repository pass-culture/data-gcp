{{ config(severity="error" if target.name in ["prod", "stg", "prd"] else "warn") }}

{#
    Every closed quarter since January 2022 is published, with its full top 5,000
    (more when books tie on the last rank). Returns the missing or short quarters.
#}
with
    expected as (
        select partition_quarter
        from
            unnest(
                generate_date_array(
                    date('2022-01-01'),
                    date_sub(
                        date_trunc(date('{{ ds() }}'), quarter), interval 1 quarter
                    ),
                    interval 1 quarter
                )
            ) as partition_quarter
    )

select expected.partition_quarter, count(books.isbn) as total_books
from expected
left join
    {{ ref("exp_data_gouv__beneficiary_booking_by_isbn") }} as books
    on expected.partition_quarter = books.partition_quarter
group by expected.partition_quarter
having count(books.isbn) < 5000
