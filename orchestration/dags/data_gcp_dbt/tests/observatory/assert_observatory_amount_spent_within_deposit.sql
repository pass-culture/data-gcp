select
    territory_code,
    period,
    avg_deposit_amount_at_expiration,
    avg_actual_amount_spent_at_expiration
from {{ ref("exp_observatory__diversity_amount") }}
where avg_actual_amount_spent_at_expiration > avg_deposit_amount_at_expiration
