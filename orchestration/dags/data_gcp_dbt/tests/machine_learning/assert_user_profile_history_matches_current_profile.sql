{{ config(severity="warn") }}

-- Reconstruction check of ml_feat__user_profile_history: for users whose profile
-- comes from
-- the address history, the current version must give today's activity, department,
-- density
-- and QPV of int_global__user_beneficiary. Returns one row when more than 5 % of
-- these users
-- differ on a field (moves without a recorded modification, ungeocoded addresses).
with
    compared as (
        select
            history.user_id,
            coalesce(history.user_activity, "")
            != coalesce(current_profile.user_activity, "") as activity_differs,
            coalesce(history.user_department_code, "-1") != coalesce(
                current_profile.user_department_code, "-1"
            ) as department_differs,
            coalesce(history.user_density_label, "non localisé") != coalesce(
                current_profile.user_density_label, "non localisé"
            ) as density_differs,
            history.user_is_in_qpv
            != coalesce(current_profile.user_is_in_qpv, false) as qpv_differs
        from {{ ref("ml_feat__user_profile_history") }} as history
        inner join
            {{ ref("int_global__user_beneficiary") }} as current_profile
            on history.user_id = current_profile.user_id
        where history.valid_to is null and history.department_source = "address_history"
    ),

    rates as (
        select
            count(*) as users,
            avg(cast(activity_differs as int64)) as activity_mismatch_rate,
            avg(cast(department_differs as int64)) as department_mismatch_rate,
            avg(cast(density_differs as int64)) as density_mismatch_rate,
            avg(cast(qpv_differs as int64)) as qpv_mismatch_rate
        from compared
    )

select *
from rates
where
    greatest(
        activity_mismatch_rate,
        department_mismatch_rate,
        density_mismatch_rate,
        qpv_mismatch_rate
    )
    > 0.05
