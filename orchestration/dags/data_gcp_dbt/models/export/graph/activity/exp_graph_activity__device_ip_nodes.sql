-- One row per user, device or IP address present in
-- exp_graph_activity__device_ip_edges.
with
    edges as (select * from {{ ref("exp_graph_activity__device_ip_edges") }}),

    fraudulent_devices as (
        select distinct concat('device_', trim(fraudulent_device_id)) as node_id
        from {{ ref("int_gsheet__fraudulent_device") }}
        where fraudulent_device_id is not null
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
    regexp_replace(nodes.node_id, r'^[a-z]+_', '') as node_label,
    fraudulent_devices.node_id is not null as is_flagged
from nodes
left join fraudulent_devices on nodes.node_id = fraudulent_devices.node_id
