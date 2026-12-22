{#
    The identifier macros (macros/function_utils/ean_identifier.sql) give the
    expected result on known codes. Returns the cases that disagree.
#}
with
    ean13_cases as (
        select code, expected
        from
            unnest(
                [
                    struct('9782070612758' as code, true as expected),
                    struct('9780804429573', true),
                    struct('9782070612759', false),
                    struct('978207061275', false),
                    struct('978207061275X', false),
                    struct('97820706127580', false),
                    struct(cast(null as string), false)
                ]
            )
    ),

    isbn10_cases as (
        select code, expected
        from
            unnest(
                [
                    struct('2070612759' as code, '9782070612758' as expected),
                    struct('080442957X', '9780804429573'),
                    struct('080442957x', '9780804429573'),
                    struct('2070612758', cast(null as string)),
                    struct('207061275', cast(null as string)),
                    struct('20706127X9', cast(null as string)),
                    struct(cast(null as string), cast(null as string))
                ]
            )
    ),

    prefix_cases as (
        select code, expected
        from
            unnest(
                [
                    struct('9782070612758' as code, true as expected),
                    struct('3600000000000', true),
                    struct('0212345678901', false),
                    struct('0412345678901', false),
                    struct('2001234567890', false),
                    struct('9771234567003', false),
                    struct('9812345678901', false),
                    struct('9912345678901', false)
                ]
            )
    )

select 'ean13_is_valid' as macro_name, code, cast(expected as string) as expected
from ean13_cases
where {{ ean13_is_valid("code") }} != expected
union all
select 'isbn10_to_ean13' as macro_name, code, expected
from isbn10_cases
where {{ isbn10_to_ean13("code") }} is distinct from expected
union all
select 'is_product_ean_prefix' as macro_name, code, cast(expected as string) as expected
from prefix_cases
where {{ is_product_ean_prefix("code") }} != expected
