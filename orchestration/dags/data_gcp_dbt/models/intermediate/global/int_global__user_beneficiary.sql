with
    deposit_grouped_by_user as (
        select
            user_id,
            min(user_age_at_deposit) as user_age_at_first_deposit,
            max(user_age_at_deposit) as user_age_at_last_deposit,
            min(deposit_creation_date) as first_deposit_creation_date,
            -- by rank, not by amount: the largest deposit is not always the last
            max(if(deposit_rank_asc = 1, deposit_amount, null)) as first_deposit_amount,
            max(if(deposit_rank_desc = 1, deposit_amount, null)) as last_deposit_amount,
            max(deposit_expiration_date) as last_deposit_expiration_date,
            sum(deposit_amount) as total_deposit_amount,
            sum(
                total_non_cancelled_individual_bookings
            ) as total_non_cancelled_individual_bookings,
            sum(total_non_cancelled_duo_bookings) as total_non_cancelled_duo_bookings,
            sum(total_free_bookings) as total_free_bookings,
            sum(total_actual_amount_spent) as total_actual_amount_spent,
            sum(total_theoretical_amount_spent) as total_theoretical_amount_spent,
            min(first_individual_booking_date) as first_individual_booking_date,
            max(last_individual_booking_date) as last_individual_booking_date,
            sum(
                case when deposit_type = "GRANT_18" then total_subcategory_booked end
            ) as total_grant_18_subcategory_booked,
            sum(
                case when deposit_type = "GRANT_15_17" then total_subcategory_booked end
            ) as total_grant_15_17_subcategory_booked,
            sum(
                total_theoretical_physical_goods_amount_spent
            ) as total_theoretical_physical_goods_amount_spent,
            sum(
                total_theoretical_digital_goods_amount_spent
            ) as total_theoretical_digital_goods_amount_spent,
            sum(
                total_theoretical_outings_amount_spent
            ) as total_theoretical_outings_amount_spent,
            sum(total_diversity_score) as total_diversity_score,
            max(first_booking_type) as first_booking_type,
            max(first_paid_booking_type) as first_paid_booking_type,
            min(first_paid_booking_date) as first_paid_booking_date,
            sum(
                case when deposit_rank_desc = 1 then total_actual_amount_spent end
            ) as total_deposit_actual_amount_spent,
            sum(
                case
                    when deposit_rank_desc = 1
                    then total_theoretical_amount_spent_in_digital_goods
                end
            ) as total_last_deposit_digital_goods_amount_spent,
            sum(
                case when deposit_rank_desc = 1 then total_theoretical_amount_spent end
            ) as total_last_deposit_theoretical_amount_spent,
            min(deposit_creation_date) as user_activation_date,
            max(last_recredit_date) as last_recredit_date,
            sum(total_recredit) as total_recredit,
            sum(total_recredit_amount) as total_recredit_amount,
            max(
                case when deposit_rank_asc = 1 then deposit_type end
            ) as first_deposit_type,
            max(
                case when deposit_rank_desc = 1 then deposit_type end
            ) as current_deposit_type,
            max(
                case when deposit_rank_asc = 1 then deposit_reform_category end
            ) as user_first_deposit_reform_category,
            max(
                case when deposit_rank_desc = 1 then deposit_reform_category end
            ) as user_current_deposit_reform_category,
            -- credit_17 / credit_18 across the March 2025 reform
            min(deposit_credit_17_date) as first_credit_17_date,
            min(deposit_credit_18_date) as first_credit_18_date,
            logical_or(deposit_has_credit_before_18) as user_has_credit_before_18
        from {{ ref("int_global__deposit") }}
        group by user_id
    )

select
    u.user_id,
    u.user_activity,
    u.user_civility,
    u.user_school_type,
    u.user_is_active,
    u.user_age,
    u.user_creation_date,
    u.user_age_at_creation,
    u.user_birth_date,
    u.user_has_enabled_marketing_email,
    u.user_has_enabled_marketing_push,
    u.user_subscribed_themes,
    u.is_theme_subscribed,
    u.is_email_deleted,
    u.user_identity_hash,
    coalesce(
        ui.user_iris_internal_id, "00000000000000000000000000000000"
    ) as user_iris_internal_id,
    coalesce(ui.user_department_code, "-1") as user_department_code,
    coalesce(ui.user_postal_code, "-1") as user_postal_code,
    coalesce(ui.user_region_name, "non localisé") as user_region_name,
    coalesce(ui.user_department_name, "non localisé") as user_department_name,
    coalesce(ui.user_city, "non localisé") as user_city,
    coalesce(ui.user_city_code, "-1") as user_city_code,
    coalesce(ui.user_municipality_code, "-1") as user_municipality_code,
    coalesce(ui.user_municipality_label, "non localisé") as user_municipality_label,
    coalesce(ui.user_epci, "non localisé") as user_epci,
    coalesce(ui.user_epci_code, "-1") as user_epci_code,
    coalesce(ui.user_academy_name, "non localisé") as user_academy_name,
    coalesce(ui.user_density_label, "non localisé") as user_density_label,
    coalesce(ui.user_macro_density_label, "non localisé") as user_macro_density_label,
    coalesce(ui.user_density_level, null) as user_density_level,
    coalesce(ui.user_is_in_qpv, false) as user_is_in_qpv,
    case when ui.user_is_in_qpv then ui.qpv_code end as user_qpv_code,
    case
        when ui.user_is_in_qpv
        then ui.qpv_name
        when ui.user_latitude is not null and ui.user_longitude is not null
        then "hors QPV"
        else "non localisé"
    end as user_qpv_name,
    case when ui.user_is_in_qpv then ui.qpv_municipality end as user_qpv_municipality,
    u.user_humanized_id,
    dgu.user_age_at_first_deposit,
    dgu.user_age_at_last_deposit,
    dgu.first_deposit_creation_date,
    dgu.total_deposit_amount,
    dgu.user_activation_date,
    dgu.first_individual_booking_date,
    dgu.total_actual_amount_spent,
    dgu.total_theoretical_amount_spent,
    dgu.total_theoretical_digital_goods_amount_spent,
    dgu.total_theoretical_physical_goods_amount_spent,
    dgu.total_theoretical_outings_amount_spent,
    dgu.total_last_deposit_digital_goods_amount_spent,
    dgu.total_last_deposit_theoretical_amount_spent,
    dgu.total_deposit_actual_amount_spent,
    dgu.total_diversity_score,
    dgu.last_deposit_amount,
    dgu.last_individual_booking_date as last_booking_date,
    dgu.first_booking_type,
    dgu.first_paid_booking_type,
    dgu.total_grant_18_subcategory_booked,
    dgu.total_grant_15_17_subcategory_booked,
    ah.action_history_reason as user_suspension_reason,
    dgu.first_deposit_amount,
    dgu.last_deposit_expiration_date,
    dgu.last_recredit_date,
    dgu.total_recredit,
    dgu.total_recredit_amount,
    dgu.first_deposit_type,
    dgu.current_deposit_type,
    dgu.user_first_deposit_reform_category,
    dgu.user_current_deposit_reform_category,
    dgu.first_credit_17_date,
    dgu.first_credit_18_date,
    {{ calculate_exact_age("dgu.first_credit_17_date", "date(u.user_birth_date)") }}
    as user_age_at_first_credit_17,
    {{ calculate_exact_age("dgu.first_credit_18_date", "date(u.user_birth_date)") }}
    as user_age_at_first_credit_18,
    coalesce(dgu.user_has_credit_before_18, false) as user_has_credit_before_18,
    coalesce(
        u.user_activity = "Chômeur, En recherche d'emploi", false
    ) as user_is_unemployed,
    coalesce(
        u.user_activity in ("Collégien", "Etudiant", "Lycéen", "Apprenti", "Alternant"),
        false
    ) as user_is_in_education,
    coalesce(
        (
            (ui.qpv_name != "non localisé")
            or (
                u.user_activity
                not in ("Collégien", "Etudiant", "Lycéen", "Apprenti", "Alternant")
            )
            or (ui.user_macro_density_label = "rural")
        ),
        false
    ) as user_is_priority_public,
    coalesce(
        dgu.total_non_cancelled_individual_bookings, 0
    ) as total_non_cancelled_individual_bookings,
    coalesce(dgu.total_free_bookings, 0) as total_free_bookings,
    coalesce(
        dgu.total_non_cancelled_duo_bookings, 0
    ) as total_non_cancelled_duo_bookings,
    dgu.last_deposit_amount
    - dgu.total_last_deposit_theoretical_amount_spent
    as total_theoretical_remaining_credit,
    date_diff(
        dgu.first_individual_booking_date, dgu.first_deposit_creation_date, day
    ) as days_between_activation_date_and_first_booking_date,
    date_diff(
        dgu.first_individual_booking_date, dgu.first_deposit_creation_date, day
    ) as days_between_activation_date_and_first_booking_paid,
    coalesce(
        (
            timestamp(dgu.last_deposit_expiration_date) >= current_timestamp()
            and coalesce(dgu.total_deposit_actual_amount_spent, 0)
            < dgu.last_deposit_amount
        )
        and u.user_is_active,
        false
    ) as user_is_current_beneficiary,
    date_diff(
        date("{{ ds() }}"), cast(dgu.user_activation_date as date), day
    ) as user_seniority
from {{ ref("int_applicative__user") }} as u
left join
    {{ ref("int_applicative__action_history") }} as ah
    on u.user_id = ah.user_id
    and ah.action_history_rk = 1
left join {{ ref("int_geo__user_location") }} as ui on u.user_id = ui.user_id
left join deposit_grouped_by_user as dgu on u.user_id = dgu.user_id
where u.user_role in ("UNDERAGE_BENEFICIARY", "BENEFICIARY", "FREE_BENEFICIARY")
