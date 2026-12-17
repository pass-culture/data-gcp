{{
    config(
        **custom_incremental_config(
            incremental_strategy="insert_overwrite",
            partition_by={"field": "event_date", "data_type": "date"},
            on_schema_change="append_new_columns",
            require_partition_filter=true,
        )
    )
}}

with
    fraud_checks as (
        select
            id as check_id,
            datecreated as event_date,
            user_id,
            type as check_type,
            reason as check_reason,
            status as check_status,
            eligibility_type,
            thirdpartyid,
            result_content,
            user_is_active,
            action_history_reason,
            (
                select reasoncode
                from unnest(reasoncodes_array) as reasoncode
                with
                offset as position
                where
                    reasoncode
                    in ('DUPLICATE_USER', 'DUPLICATE_ID_PIECE_NUMBER', 'DUPLICATE_INE')
                order by position
                limit 1
            ) as duplicate_reasoncode
        from {{ ref("int_applicative__beneficiary_fraud_check") }}
    )

select
    check_id,
    event_date,
    user_id,
    check_type,
    check_reason,
    check_status,
    eligibility_type,
    thirdpartyid,
    result_content,
    user_is_active,
    action_history_reason,
    duplicate_reasoncode
from fraud_checks
where duplicate_reasoncode is not null
