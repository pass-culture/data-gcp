{{ config(materialized="table", cluster_by=["user_id"]) }}

-- Remaining credit of each user at any date, one row per user and period
-- [valid_from, valid_to), valid_to null = last change.
-- Rebuilt by replaying every dated event that changes the credit:
-- - deposit granted: + its initial amount (final amount minus later recredits);
-- - recredit (birthdays, bonus, credit carried over from a previous deposit):
-- + its amount, on its own date;
-- - booking made on a deposit: - its amount;
-- - booking cancelled while its deposit is still valid: + its amount back;
-- - deposit expires: what was left on it is lost.
-- Bookings count as spent from their creation (theoretical credit, as in
-- int_global__deposit), whether used or not.
with
    deposits as (
        select
            id as deposit_id,
            userid as user_id,
            type as deposit_type,
            cast(amount as numeric) as final_amount,
            timestamp(datecreated) as created_at,
            timestamp(expirationdate) as expires_at
        from {{ source("raw", "applicative_database_deposit") }}
        where userid is not null and datecreated is not null
    ),

    recredits as (
        select
            deposit_id,
            cast(recredit_amount as numeric) as recredit_amount,
            timestamp(recredit_creation_date) as recredited_at
        from {{ source("raw", "applicative_database_recredit") }}
        where deposit_id is not null and recredit_creation_date is not null
    ),

    recredit_totals as (
        select deposit_id, sum(recredit_amount) as total_recredit_amount
        from recredits
        group by deposit_id
    ),

    bookings as (
        select
            deposit_id,
            cast(booking_intermediary_amount as numeric) as amount,
            timestamp(booking_creation_date) as created_at,
            timestamp(booking_cancellation_date) as cancelled_at
        from {{ ref("int_global__booking") }}
        where
            deposit_id is not null
            and booking_intermediary_amount is not null
            and booking_creation_date is not null
    ),

    -- What is left on each deposit when it expires (bookings made before the
    -- expiration and not cancelled before it).
    remaining_at_expiration as (
        select
            deposits.deposit_id,
            deposits.user_id,
            deposits.expires_at,
            deposits.final_amount,
            deposits.final_amount - coalesce(
                sum(
                    case
                        when
                            bookings.created_at < deposits.expires_at
                            and (
                                bookings.cancelled_at is null
                                or bookings.cancelled_at >= deposits.expires_at
                            )
                        then bookings.amount
                    end
                ),
                0
            ) as remaining_amount
        from deposits
        left join bookings on deposits.deposit_id = bookings.deposit_id
        where deposits.expires_at is not null
        group by
            deposits.deposit_id,
            deposits.user_id,
            deposits.expires_at,
            deposits.final_amount
    ),

    -- credit_delta: change of the remaining credit;
    -- granted_delta: change of the total amount of the deposits still valid.
    events as (
        select
            deposits.user_id,
            deposits.created_at as changed_at,
            deposits.final_amount
            - coalesce(recredit_totals.total_recredit_amount, 0) as credit_delta,
            deposits.final_amount
            - coalesce(recredit_totals.total_recredit_amount, 0) as granted_delta
        from deposits
        left join recredit_totals on deposits.deposit_id = recredit_totals.deposit_id

        union all

        select
            deposits.user_id,
            recredits.recredited_at as changed_at,
            recredits.recredit_amount as credit_delta,
            recredits.recredit_amount as granted_delta
        from recredits
        inner join deposits on recredits.deposit_id = deposits.deposit_id
        where
            deposits.expires_at is null or recredits.recredited_at < deposits.expires_at

        union all

        select
            deposits.user_id,
            bookings.created_at as changed_at,
            - bookings.amount as credit_delta,
            0 as granted_delta
        from bookings
        inner join deposits on bookings.deposit_id = deposits.deposit_id
        where deposits.expires_at is null or bookings.created_at < deposits.expires_at

        union all

        select
            deposits.user_id,
            bookings.cancelled_at as changed_at,
            bookings.amount as credit_delta,
            0 as granted_delta
        from bookings
        inner join deposits on bookings.deposit_id = deposits.deposit_id
        where
            bookings.cancelled_at is not null
            and (
                deposits.expires_at is null
                or (
                    bookings.created_at < deposits.expires_at
                    and bookings.cancelled_at < deposits.expires_at
                )
            )

        union all

        select
            user_id,
            expires_at as changed_at,
            - remaining_amount as credit_delta,
            - final_amount as granted_delta
        from remaining_at_expiration
    ),

    changes as (
        select
            user_id,
            changed_at,
            sum(credit_delta) as credit_delta,
            sum(granted_delta) as granted_delta
        from events
        group by user_id, changed_at
    )

select
    user_id,
    changed_at as valid_from,
    sum(credit_delta) over user_timeline as remaining_credit,
    sum(granted_delta) over user_timeline as active_deposit_amount,
    lead(changed_at) over (partition by user_id order by changed_at) as valid_to
from changes
window
    user_timeline as (
        partition by user_id
        order by changed_at
        rows between unbounded preceding and current row
    )
