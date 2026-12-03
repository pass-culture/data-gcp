select
    bfd.id,
    bfd.datecreated,
    bfd.user_id,
    bfd.type,
    bfd.reason,
    bfd.reasoncodes,
    if(
        bfd.reason_codes_all is null or bfd.reason_codes_all = '',
        [],
        split(bfd.reason_codes_all, ',')
    ) as reason_codes_array,
    regexp_extract(
        bfd.reason,
        r"(?i)(?:est déjà pris(?:e)? par l'utilisateur|duplicat de l'utilisateur) ([0-9]+)"
    ) as duplicate_original_user_id,
    bfd.status,
    bfd.eligibility_type,
    bfd.thirdpartyid,
    bfd.result_content,
    u.user_is_active,
    ah.action_history_reason
from {{ source("raw", "applicative_database_beneficiary_fraud_check") }} as bfd
left join {{ ref("int_applicative__user") }} as u on u.user_id = bfd.user_id
left join
    {{ ref("int_applicative__action_history") }} as ah
    on ah.user_id = u.user_id
    and action_history_rk = 1
