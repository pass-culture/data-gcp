with
    activity as (
        select
            partition_month,
            scholar_year,
            institution_region_name as region_name,
            institution_academy_name as academy_name,
            institution_department_name as department_name,
            sum(total_institutions) as total_institutions,
            sum(total_engaged_institutions) as total_engaged_institutions,
            sum(total_ever_credited_institutions) as total_ever_credited_institutions,
            sum(total_deposit) as total_deposit,
            sum(cumulative_deposit) as cumulative_deposit
        from {{ ref("metrics_institution__activity") }}
        where partition_month < date_trunc(date('{{ ds() }}'), month)
        group by
            partition_month, scholar_year, region_name, academy_name, department_name
    ),

    bookings as (
        select
            partition_month,
            scholar_year,
            institution_department_name as department_name,
            sum(cumulative_total_collective_amount_spent) as cumulative_amount_spent,
            sum(
                cumulative_total_reimbursed_collective_amount
            ) as cumulative_reimbursed_amount
        from {{ ref("metrics_institution__booking_collective") }}
        where partition_month < date_trunc(date('{{ ds() }}'), month)
        group by partition_month, scholar_year, department_name
    ),

    joined as (
        select
            activity.region_name,
            activity.academy_name,
            coalesce(
                activity.partition_month, bookings.partition_month
            ) as partition_month,
            coalesce(activity.scholar_year, bookings.scholar_year) as scholar_year,
            coalesce(
                activity.department_name, bookings.department_name
            ) as department_name,
            coalesce(activity.total_institutions, 0) as total_institutions,
            coalesce(
                activity.total_engaged_institutions, 0
            ) as total_engaged_institutions,
            coalesce(
                activity.total_ever_credited_institutions, 0
            ) as total_ever_credited_institutions,
            coalesce(activity.total_deposit, 0) as total_deposit,
            coalesce(activity.cumulative_deposit, 0) as cumulative_deposit,
            coalesce(bookings.cumulative_amount_spent, 0) as cumulative_amount_spent,
            coalesce(
                bookings.cumulative_reimbursed_amount, 0
            ) as cumulative_reimbursed_amount
        from activity
        full outer join
            bookings
            on activity.partition_month = bookings.partition_month
            and activity.scholar_year = bookings.scholar_year
            and coalesce(activity.department_name, '')
            = coalesce(bookings.department_name, '')
    )

select
    joined.partition_month,
    joined.scholar_year,
    joined.region_name,
    joined.academy_name,
    rd.num_dep as department_code,
    joined.department_name,
    joined.total_institutions,
    joined.total_engaged_institutions,
    joined.total_ever_credited_institutions,
    joined.total_deposit,
    joined.cumulative_deposit,
    joined.cumulative_amount_spent,
    joined.cumulative_reimbursed_amount,
    if(
        joined.department_name is null,
        null,
        {{ insee_region_code("coalesce(rd.region_code, -1)") }}
    ) as region_code
from joined
left join
    {{ source("seed", "region_department") }} as rd
    on joined.department_name = rd.dep_name
