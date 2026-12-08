{{
    config(
        materialized="table",
        partition_by={"field": "event_date", "data_type": "date"},
        cluster_by=["user_id"],
    )
}}

-- User features at the date of each training event: one row per
-- (user, event date) of the click training data, every value computed only
-- from data before that date (no leakage):
-- - profile: the ml_feat__user_profile_history version valid just before it;
-- - counters: running totals of the last active day before it
-- (ml_feat__user_activity_cumulative);
-- - remaining credit: the ml_feat__user_credit_history version valid just
-- before it.
-- A value that cannot be known at the date stays null, with a flag.
with
    -- Dates of the v2 clicks (ml_reco__two_tower_click_event, its whole window),
    -- plus the evaluation cutoff T for every user who clicks from T on
    -- (features of the test users at T, see ml_reco__two_tower_eval_user).
    events as (
        select distinct user_id, event_date
        from {{ ref("ml_reco__two_tower_click_event") }}
        where event_date >= {{ two_tower_click_window_start() }}
        union distinct
        select distinct user_id, {{ two_tower_eval_cutoff_date() }} as event_date
        from {{ ref("ml_reco__two_tower_click_event") }}
        where event_date >= {{ two_tower_eval_cutoff_date() }}
    ),

    profile_at_date as (
        select
            events.user_id,
            events.event_date,
            history.user_creation_date,
            history.user_birth_date,
            history.user_civility,
            history.user_activity,
            history.user_department_code,
            history.department_source,
            history.user_density_label,
            history.user_density_macro_level,
            history.user_is_in_qpv
        from events
        left join
            {{ ref("ml_feat__user_profile_history") }} as history
            on events.user_id = history.user_id
            and history.valid_from < timestamp(events.event_date)
            and (
                history.valid_to is null
                or history.valid_to >= timestamp(events.event_date)
            )
    ),

    counters_at_date as (
        select
            events.user_id,
            events.event_date,
            cumulative.booking_cnt,
            cumulative.favorite_cnt,
            cumulative.consult_cnt,
            cumulative.active_days
        from events
        left join
            {{ ref("ml_feat__user_activity_cumulative") }} as cumulative
            on events.user_id = cumulative.user_id
            and events.event_date > cumulative.activity_date
        qualify
            row_number() over (
                partition by events.user_id, events.event_date
                order by cumulative.activity_date desc
            )
            = 1
    ),

    credit_at_date as (
        select
            events.user_id,
            events.event_date,
            credit.remaining_credit,
            credit.active_deposit_amount
        from events
        inner join
            {{ ref("ml_feat__user_credit_history") }} as credit
            on events.user_id = credit.user_id
            and credit.valid_from < timestamp(events.event_date)
            and (
                credit.valid_to is null
                or credit.valid_to >= timestamp(events.event_date)
            )
    )

select
    events.user_id,
    events.event_date,
    {{ calculate_exact_age("events.event_date", "profile.user_birth_date") }}
    as user_age,
    date_diff(
        events.event_date, date(profile.user_creation_date), day
    ) as user_account_days,
    coalesce(counters.active_days, 0) as user_active_days,
    profile.user_civility,
    profile.user_activity,
    profile.user_department_code,
    profile.department_source,
    profile.user_density_label,
    profile.user_density_macro_level,
    coalesce(profile.user_is_in_qpv, false) as user_is_in_qpv,
    coalesce(counters.booking_cnt, 0) as booking_cnt,
    coalesce(counters.favorite_cnt, 0) as favorite_cnt,
    coalesce(counters.consult_cnt, 0) as consult_cnt,
    credit.remaining_credit as user_remaining_credit,
    credit.active_deposit_amount as user_active_deposit_amount,
    safe_divide(
        credit.remaining_credit, credit.active_deposit_amount
    ) as user_remaining_credit_ratio,
    coalesce(credit.active_deposit_amount > 0, false) as has_active_deposit,
    credit.user_id is not null as has_had_deposit,
    profile.user_creation_date is not null as has_profile,
    profile.user_civility is not null as has_civility,
    coalesce(
        profile.department_source = "address_history", false
    ) as has_profile_address
from events
left join
    profile_at_date as profile
    on events.user_id = profile.user_id
    and events.event_date = profile.event_date
left join
    counters_at_date as counters
    on events.user_id = counters.user_id
    and events.event_date = counters.event_date
left join
    credit_at_date as credit
    on events.user_id = credit.user_id
    and events.event_date = credit.event_date
