{#
    Staging only: the staging database is anonymised (every date of birth is
    2001-01-01, the ADAGE sandbox has no engaged pupils), so most beneficiary and
    pupil indicators are 0 there. These macros rebuild plausible values,
    deterministic per user or department, so that exports can be checked on
    staging. They are never used outside ENV_SHORT_NAME = stg.
#}
{% macro use_stg_synthetic_data() %}
    {{ return(var("ENV_SHORT_NAME") == "stg") }}
{% endmacro %}

{#
    Date of birth consistent with the credits of the user: 18 on the day of a
    GRANT_18, 15 to 17 for a GRANT_15_17, 15 to 19 for a GRANT_FREE. A GRANT_17_18
    is opened at 17 or 18: half and half while both ages entered (until August
    2025), then 85 % at 17. The credit that fixes the age the most is used.
    Only 80 % of the users get one, so that coverage stays near its real level;
    the others keep the anonymised date.
#}
{% macro stg_synthetic_birth_date() %}
    with
        reference_deposit as (
            select
                userid as user_id,
                type as deposit_type,
                date(datecreated) as deposit_date
            from {{ source("raw", "applicative_database_deposit") }}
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
        )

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
{% endmacro %}

{#
    ADAGE pupils of a department (int_kpi__student_coverage): eligible = its 11
    to 17 year olds (INSEE estimate of the 15-17 year olds x 7/3); engaged = a
    share that grows from 15 % in September to 65 % in July, +/- 20 % by
    department.
#}
{% macro stg_synthetic_adage_pupils() %}
    select
        department_code,
        round(sum(population) * 7 / 3) as total_pupils,
        0.8
        + 0.4 * mod(abs(farm_fingerprint(department_code)), 100) / 100 as rate_factor
    from {{ source("raw", "population_department") }}
    where
        snapshot_month
        = (select max(snapshot_month) from {{ source("raw", "population_department") }})
        and age between 15 and 17
    group by department_code
{% endmacro %}
