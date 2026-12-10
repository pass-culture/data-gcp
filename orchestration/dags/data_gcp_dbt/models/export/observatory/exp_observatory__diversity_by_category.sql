{% set last_month = observatory_last_month() %}

with
    expired as (
        select
            td.territory_code,
            sum(
                d.total_expired_deposit_beneficiaries
            ) as total_expired_deposit_beneficiaries
        from {{ ref("exp_base__diversity") }} as d
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on d.department_code = td.department_code
        where
            d.deposit_expiration_month
            between date_sub(date("{{ last_month }}"), interval 11 month) and date(
                "{{ last_month }}"
            )
        group by td.territory_code
    ),

    by_category as (
        select
            td.territory_code,
            c.offer_category_id,
            sum(
                c.total_category_booked_beneficiaries
            ) as total_category_booked_beneficiaries
        from {{ ref("exp_base__diversity_by_category") }} as c
        inner join
            {{ ref("exp_observatory__territory_department") }} as td
            on c.department_code = td.department_code
        where
            c.deposit_expiration_month
            between date_sub(date("{{ last_month }}"), interval 11 month) and date(
                "{{ last_month }}"
            )
        group by td.territory_code, c.offer_category_id
    ),

    ranked as (
        select
            by_category.territory_code,
            by_category.offer_category_id,
            by_category.total_category_booked_beneficiaries,
            cast(
                round(
                    100 * safe_divide(
                        by_category.total_category_booked_beneficiaries,
                        expired.total_expired_deposit_beneficiaries
                    )
                ) as int64
            ) as item_share,
            row_number() over (
                partition by by_category.territory_code
                order by
                    by_category.total_category_booked_beneficiaries desc,
                    by_category.offer_category_id asc
            ) as item_rank
        from by_category
        inner join expired on by_category.territory_code = expired.territory_code
        where by_category.total_category_booked_beneficiaries > 0
    )

select
    ranked.territory_code,
    date("{{ last_month }}") as last_month,
    ranked.item_rank,
    ranked.offer_category_id as item_code,
    coalesce(l.offer_category_label, ranked.offer_category_id) as item_label,
    ranked.total_category_booked_beneficiaries as item_value,
    ranked.item_share
from ranked
left join
    {{ ref("exp_base__label_offer_category") }} as l
    on ranked.offer_category_id = l.offer_category_id
where ranked.item_rank <= 6
