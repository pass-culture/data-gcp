{{ config(severity="warn") }}

-- Reconstruction check of ml_feat__user_credit_history: today's version must give,
-- for users with a deposit valid today, the deposit amount (raw, recredits
-- included) minus the theoretical amount spent of int_global__deposit, summed
-- over their valid deposits. Returns one row when more than 1 % of these users
-- differ by more than 1 cent.
with
    expected as (
        select
            raw_deposit.userid as user_id,
            sum(
                cast(raw_deposit.amount as numeric)
                - cast(global_deposit.total_theoretical_amount_spent as numeric)
            ) as expected_remaining_credit
        from {{ source("raw", "applicative_database_deposit") }} as raw_deposit
        inner join
            {{ ref("int_global__deposit") }} as global_deposit
            on raw_deposit.id = global_deposit.deposit_id
        where
            timestamp(raw_deposit.datecreated) <= current_timestamp()
            and (
                raw_deposit.expirationdate is null
                or timestamp(raw_deposit.expirationdate) > current_timestamp()
            )
        group by raw_deposit.userid
    ),

    current_credit as (
        select user_id, remaining_credit
        from {{ ref("ml_feat__user_credit_history") }}
        where
            valid_from <= current_timestamp()
            and (valid_to is null or valid_to > current_timestamp())
    ),

    compared as (
        select
            abs(
                coalesce(current_credit.remaining_credit, 0)
                - expected.expected_remaining_credit
            )
            > 0.01 as credit_differs
        from expected
        left join current_credit on expected.user_id = current_credit.user_id
    ),

    rates as (
        select count(*) as users, avg(cast(credit_differs as int64)) as mismatch_rate
        from compared
    )

select *
from rates
where mismatch_rate > 0.01
