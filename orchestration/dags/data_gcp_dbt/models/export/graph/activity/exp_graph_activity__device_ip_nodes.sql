-- One row per user, device or IP address present in
-- exp_graph_activity__device_ip_edges.
with
    edges as (select * from {{ ref("exp_graph_activity__device_ip_edges") }}),

    -- One row per device. When it is listed twice, a decision wins over a suspicion.
    listed_devices as (
        select
            fraudulent_device_status as flag_status,
            fraudulent_device_reason as flag_reason,
            concat('device_', fraudulent_device_id) as node_id
        from {{ ref("int_gsheet__fraudulent_device") }}
        qualify
            row_number() over (
                partition by fraudulent_device_id
                order by
                    case
                        fraudulent_device_status
                        when 'confirmed'
                        then 1
                        when 'cleared'
                        then 2
                        else 3
                    end asc,
                    fraudulent_device_tagged_date desc,
                    fraudulent_device_reason asc
            )
            = 1
    ),

    nodes as (
        select
            source_id as node_id,
            'user' as node_type,
            case
                when sum(total_pro_connections) = 0
                then 'app'
                when sum(total_pro_connections) = sum(total_connections)
                then 'pro'
                else 'app_and_pro'
            end as user_activity,
            count(*) as total_links,
            min(first_seen_date) as first_seen_date,
            max(last_seen_date) as last_seen_date
        from edges
        group by source_id
        union all
        select
            target_id as node_id,
            link_type as node_type,
            cast(null as string) as user_activity,
            count(*) as total_links,
            min(first_seen_date) as first_seen_date,
            max(last_seen_date) as last_seen_date
        from edges
        group by target_id, link_type
    )

select
    nodes.node_id,
    nodes.node_type,
    nodes.user_activity,
    nodes.total_links,
    nodes.first_seen_date,
    nodes.last_seen_date,
    listed_devices.flag_status,
    listed_devices.flag_reason,
    regexp_replace(nodes.node_id, r'^[a-z]+_', '') as node_label,
    coalesce(
        listed_devices.flag_status in ('suspected', 'confirmed'), false
    ) as is_flagged
from nodes
left join listed_devices on nodes.node_id = listed_devices.node_id
