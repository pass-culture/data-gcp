with
    reference_deposit as (
        select
            userid as user_id, type as deposit_type, date(datecreated) as deposit_date
        from {{ source("raw_eu9", "applicative_database_deposit") }}
        where mod(abs(farm_fingerprint(concat(userid, "keep"))), 100) < 80
        qualify
            row_number() over (
                partition by userid
                order by
                    case
                        type
                        when "GRANT_18"
                        then 1
                        when "GRANT_17_18"
                        then 2
                        when "GRANT_15_17"
                        then 3
                        else 4
                    end,
                    datecreated
            )
            = 1
    ),

    age_at_deposit as (
        select
            user_id,
            deposit_date,
            case
                when deposit_type = "GRANT_18"
                then 18
                when
                    deposit_type = "GRANT_17_18"
                    and mod(abs(farm_fingerprint(concat(user_id, "age"))), 100)
                    < if(deposit_date < date("2025-09-01"), 50, 85)
                then 17
                when deposit_type = "GRANT_17_18"
                then 18
                else 15
            end as years,
            case
                when deposit_type in ("GRANT_18", "GRANT_17_18")
                then 300
                when deposit_type = "GRANT_15_17"
                then 1000
                else 1800
            end as max_extra_days
        from reference_deposit
    ),

    synthetic_birth_date as (
        select
            user_id,
            greatest(
                date("2000-05-01"),
                date_sub(
                    date_sub(deposit_date, interval years year),
                    interval mod(abs(farm_fingerprint(user_id)), max_extra_days) day
                )
            ) as birth_date
        from age_at_deposit
    )

select
    u.* replace (  -- noqa: AM04
        if(
            u.user_birth_date = datetime("2001-01-01"),
            coalesce(datetime(s.birth_date), u.user_birth_date),
            u.user_birth_date
        ) as user_birth_date,
        if(
            u.user_validated_birth_date = date("2001-01-01"),
            coalesce(s.birth_date, u.user_validated_birth_date),
            u.user_validated_birth_date
        ) as user_validated_birth_date
    )
from {{ source("raw_eu9", "applicative_database_user") }} as u
left join synthetic_birth_date as s on u.user_id = s.user_id
