-- Links between users and the devices / IP addresses they connected with, kept only
-- when the device or IP is shared. One row per user x device or user x IP.
{% set window_days = 30 %}
{% set min_users = 2 %}

with
    connections as (
        select
            partition_date,
            url_path = '/users/current' as is_pro,
            nullif(trim(device_id), '') as device_id,
            nullif(trim(source_ip), '') as source_ip,
            nullif(
                trim(
                    coalesce(
                        cast(user_id as string),
                        regexp_replace(cast(extra_user_id as string), r'\.0$', '')
                    )
                ),
                ''
            ) as user_id
        from {{ ref("int_pcapi__native_log") }}
        where
            partition_date
            > date_sub(date('{{ ds() }}'), interval {{ window_days }} day)
            and partition_date <= date('{{ ds() }}')
    ),

    links as (
        select
            user_id,
            partition_date,
            is_pro,
            'device' as link_type,
            device_id as link_value
        from connections
        union all
        select
            user_id, partition_date, is_pro, 'ip' as link_type, source_ip as link_value
        from connections
    ),

    edges as (
        select
            user_id,
            link_type,
            link_value,
            count(*) as total_connections,
            countif(is_pro) as total_pro_connections,
            count(distinct partition_date) as total_active_days,
            min(partition_date) as first_seen_date,
            max(partition_date) as last_seen_date
        from links
        where user_id is not null and link_value is not null
        group by user_id, link_type, link_value
    )

select
    link_type,
    total_connections,
    total_pro_connections,
    total_active_days,
    first_seen_date,
    last_seen_date,
    concat('user_', user_id) as source_id,
    concat(link_type, '_', link_value) as target_id
from edges
where true
qualify count(*) over (partition by link_type, link_value) >= {{ min_users }}
