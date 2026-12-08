{{ config(materialized="table", cluster_by=["user_id"]) }}

-- SCD2 of the user profile, to read a user's profile as it was at any date:
-- one row per user and period [valid_from, valid_to), valid_to null = current.
--
-- The past is reconstructed from existing sources:
-- - address and declared activity: every profile completion and modification
-- (int_history__user_beneficiary_information_history, geolocated);
-- the department code comes from the IRIS of each address version;
-- - before any address version: the department of the user table
-- (current value, department_source = 'user_table');
-- - civility: known from the first deposit (identity verified),
-- else from account creation;
-- - birth date and creation date: fixed values of the user table.
-- Changes of civility or birth date are not recorded: their current value
-- applies to the whole history.
with
    users as (
        select
            user_id,
            user_civility,
            timestamp(user_creation_date) as user_creation_date,
            date(user_birth_date) as user_birth_date
        from {{ ref("int_applicative__user") }}
        where user_creation_date is not null
    ),

    current_department as (
        select user_id, nullif(user_department_code, "-1") as user_department_code
        from {{ ref("int_geo__user_location") }}
    ),

    first_deposit as (
        select user_id, timestamp(min(deposit_creation_date)) as first_deposit_date
        from {{ ref("int_global__deposit") }}
        group by user_id
    ),

    -- Change points. Each kind sets its own group of attributes (a struct), the
    -- others are
    -- null; groups are forward-filled independently below, so a field that is
    -- legitimately
    -- null in a version (e.g. no QPV) is not replaced by an older value.
    creation_points as (
        select
            users.user_id,
            users.user_creation_date as change_at,
            struct(users.user_birth_date as user_birth_date) as birth,
            cast(null as struct<user_civility string>) as civility,
            cast(
                null as struct<
                    user_activity string,
                    user_postal_code string,
                    user_department_code string,
                    user_iris_internal_id string,
                    user_density_label string,
                    user_density_macro_level string,
                    user_qpv_code string
                >
            ) as address
        from users
    ),

    civility_points as (
        select
            users.user_id,
            greatest(
                users.user_creation_date,
                coalesce(first_deposit.first_deposit_date, users.user_creation_date)
            ) as change_at,
            cast(null as struct<user_birth_date date>) as birth,
            struct(users.user_civility as user_civility) as civility,
            cast(
                null as struct<
                    user_activity string,
                    user_postal_code string,
                    user_department_code string,
                    user_iris_internal_id string,
                    user_density_label string,
                    user_density_macro_level string,
                    user_qpv_code string
                >
            ) as address
        from users
        left join first_deposit on users.user_id = first_deposit.user_id
        where users.user_civility is not null
    ),

    address_points as (
        select
            history.user_id,
            timestamp(history.user_information_created_at) as change_at,
            cast(null as struct<user_birth_date date>) as birth,
            cast(null as struct<user_civility string>) as civility,
            struct(
                history.user_activity as user_activity,
                history.user_postal_code as user_postal_code,
                iris.department_code as user_department_code,
                history.user_iris_internal_id as user_iris_internal_id,
                history.user_density_label as user_density_label,
                cast(
                    history.user_density_macro_level as string
                ) as user_density_macro_level,
                history.user_qpv_code as user_qpv_code
            ) as address
        from {{ ref("int_history__user_beneficiary_information_history") }} as history
        left join
            {{ ref("int_seed__geo_iris") }} as iris
            on history.user_iris_internal_id = iris.iris_internal_id
        where history.user_information_created_at is not null
    ),

    all_points as (
        select *
        from creation_points
        union all
        select *
        from civility_points
        union all
        select *
        from address_points
    ),

    -- One row per user and instant: when several changes share a timestamp,
    -- keep one value per group.
    points as (
        select
            user_id,
            change_at,
            array_agg(birth ignore nulls order by change_at)[safe_offset(0)] as birth,
            array_agg(civility ignore nulls order by change_at)[
                safe_offset(0)
            ] as civility,
            array_agg(address ignore nulls order by change_at)[
                safe_offset(0)
            ] as address
        from all_points
        group by user_id, change_at
    ),

    filled as (
        select
            points.user_id,
            points.change_at,
            last_value(points.birth ignore nulls) over user_timeline as birth,
            last_value(points.civility ignore nulls) over user_timeline as civility,
            last_value(points.address ignore nulls) over user_timeline as address
        from points
        window
            user_timeline as (
                partition by points.user_id
                order by points.change_at
                rows between unbounded preceding and current row
            )
    ),

    versions as (
        select
            filled.user_id,
            filled.change_at,
            users.user_creation_date,
            filled.birth.user_birth_date,
            filled.civility.user_civility,
            filled.address.user_activity,
            filled.address.user_postal_code,
            filled.address.user_iris_internal_id,
            filled.address.user_density_label,
            filled.address.user_density_macro_level,
            filled.address.user_qpv_code,
            coalesce(
                filled.address.user_department_code,
                current_department.user_department_code
            ) as user_department_code,
            case
                when filled.address.user_department_code is not null
                then "address_history"
                when current_department.user_department_code is not null
                then "user_table"
            end as department_source
        from filled
        inner join users on filled.user_id = users.user_id
        left join current_department on filled.user_id = current_department.user_id
    ),

    -- Collapse consecutive versions with identical attributes.
    deduplicated as (
        select *
        from versions
        qualify
            to_json_string(
                (
                    user_birth_date,
                    user_civility,
                    user_activity,
                    user_postal_code,
                    user_department_code,
                    department_source,
                    user_iris_internal_id,
                    user_density_label,
                    user_density_macro_level,
                    user_qpv_code
                )
            ) is distinct from lag(
                to_json_string(
                    (
                        user_birth_date,
                        user_civility,
                        user_activity,
                        user_postal_code,
                        user_department_code,
                        department_source,
                        user_iris_internal_id,
                        user_density_label,
                        user_density_macro_level,
                        user_qpv_code
                    )
                )
            ) over (partition by user_id order by change_at)
    )

select
    user_id,
    change_at as valid_from,
    user_creation_date,
    user_birth_date,
    user_civility,
    user_activity,
    user_postal_code,
    user_department_code,
    department_source,
    user_iris_internal_id,
    user_density_label,
    user_density_macro_level,
    user_qpv_code,
    lead(change_at) over (partition by user_id order by change_at) as valid_to,
    user_qpv_code is not null as user_is_in_qpv
from deduplicated
