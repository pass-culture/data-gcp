{% set last_month = observatory_last_month() %}
{# first month of the last complete quarter #}
{% set last_quarter = (
    "date_sub(date_trunc(date_add(date('"
    ~ last_month
    ~ "'), interval 1 month), quarter), interval 3 month)"
) %}

with
    by_quarter as (
        select
            td.territory_code,
            date_trunc(d.deposit_expiration_month, quarter) as quarter_month,
            sum(
                if(
                    d.total_deposit_amount_at_expiration is null,
                    0,
                    d.total_expired_deposit_beneficiaries
                )
            ) as total_beneficiaries_with_amount,
            sum(d.total_deposit_amount_at_expiration) as total_deposit_amount,
            sum(d.total_actual_amount_spent_at_expiration) as total_amount_spent
        from {{ ref("exp_base__diversity") }} as d
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on d.department_code = td.department_code
        where
            d.deposit_expiration_month
            between date_sub({{ last_quarter }}, interval 24 month) and date_add(
                {{ last_quarter }}, interval 2 month
            )
        group by td.territory_code, quarter_month
    )

select
    territory_code,
    date("{{ last_month }}") as last_month,
    quarter_month,
    format_date("%Y-Q%Q", quarter_month) as period,
    cast(
        round(
            safe_divide(total_deposit_amount, total_beneficiaries_with_amount)
        ) as int64
    ) as avg_deposit_amount_at_expiration,
    cast(
        round(safe_divide(total_amount_spent, total_beneficiaries_with_amount)) as int64
    ) as avg_actual_amount_spent_at_expiration
from by_quarter
where total_beneficiaries_with_amount > 0
