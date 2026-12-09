{{
    config(
        **custom_incremental_config(
            incremental_strategy="insert_overwrite",
            partition_by={"field": "partition_month", "data_type": "date"},
            cluster_by=["user_id"],
        )
    )
}}

{#
    Address of each beneficiary at the end of each month: the last address declared
    (profile completion or profile modification) on or before that month. The current
    month is rewritten on each run, past months stay as they were declared, so a rate
    by territory keeps the address of its date instead of the latest one.
#}
with
    -- rows that carry an address: an activity-only change must not erase it
    address_change as (
        select
            user_id,
            user_information_rank,
            user_information_created_at,
            user_postal_code,
            user_city,
            date(date_trunc(user_information_created_at, month)) as change_month
        from {{ ref("int_history__user_beneficiary_information_history") }}
        where user_postal_code is not null
    ),

    -- last address declared in each month
    monthly_change as (
        select *
        from address_change
        qualify
            row_number() over (
                partition by user_id, change_month order by user_information_rank desc
            )
            = 1
    ),

    -- each address holds from its month until the month before the next change
    address_period as (
        select
            *,
            lead(change_month) over (
                partition by user_id order by change_month
            ) as next_change_month
        from monthly_change
    ),

    user_month as (
        select
            partition_month,
            address_period.user_id,
            address_period.user_information_rank,
            address_period.user_information_created_at as user_address_declared_at,
            address_period.user_postal_code,
            address_period.user_city
        from address_period
        cross join
            unnest(
                generate_date_array(
                    address_period.change_month,
                    coalesce(
                        date_sub(address_period.next_change_month, interval 1 month),
                        date(date_trunc(date("{{ ds() }}"), month))
                    ),
                    interval 1 month
                )
            ) as partition_month
    )

select
    partition_month,
    user_id,
    user_information_rank,
    user_address_declared_at,
    user_postal_code,
    user_city,
    case
        when user_postal_code = "97150"
        then "978"
        when user_postal_code = "97133"
        then "977"
        when left(user_postal_code, 3) = "978"
        then "974"
        when left(user_postal_code, 2) in ("97", "98")
        then left(user_postal_code, 3)
        when left(user_postal_code, 3) in ("200", "201", "209", "205")
        then "2A"
        when left(user_postal_code, 3) in ("202", "206")
        then "2B"
        else left(user_postal_code, 2)
    end as user_department_code
from user_month
{% if is_incremental() %}
    where partition_month = date(date_trunc(date("{{ ds() }}"), month))
{% endif %}
