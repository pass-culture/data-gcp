with
    -- history from the MEP Campaigns API, shut down on 2026-12-31
    mep_campaigns as (
        select
            stats.date,
            stats.operating_system,
            stats.campaign_token,
            ref.name as campaign_name,
            stats.version,
            stats.sent,
            stats.sent_optins,
            stats.direct_open,
            stats.influenced_open,
            stats.reengaged,
            stats.errors,
            timestamp(stats.update_date) as update_date
        from `{{ bigquery_raw_dataset }}.batch_campaigns_stats` stats
        left join
            (
                select campaign_token, operating_system, name
                from `{{ bigquery_raw_dataset }}.batch_campaigns_ref_ios`
                union all
                select campaign_token, operating_system, name
                from `{{ bigquery_raw_dataset }}.batch_campaigns_ref_android`
            ) ref
            on stats.campaign_token = ref.campaign_token
            and stats.operating_system = ref.operating_system
        qualify
            row_number() over (
                partition by
                    stats.date,
                    stats.operating_system,
                    stats.campaign_token,
                    stats.version
                order by stats.update_date desc
            )
            = 1
    ),

    orchestrations as (
        select *
        from `{{ bigquery_raw_dataset }}.batch_orchestrations`
        qualify
            row_number() over (partition by orchestration_id order by update_date desc)
            = 1
    ),

    messages as (
        select *
        from `{{ bigquery_raw_dataset }}.batch_orchestrations_messages`
        qualify
            row_number() over (
                partition by orchestration_id, version, platform
                order by update_date desc
            )
            = 1
    ),

    orchestrations_stats as (
        select *
        from `{{ bigquery_raw_dataset }}.batch_orchestrations_stats`
        where platform in ('ios', 'android') and breakdown in ('total', 'version')
        qualify
            row_number() over (
                partition by date, orchestration_id, breakdown, breakdown_id, platform
                order by update_date desc
            )
            = 1
    ),

    -- as in the MEP history, an A/B test has one row per version and no total
    orchestrations_stats_by_version as (
        select *
        from orchestrations_stats
        qualify
            breakdown = 'version'
            or countif(breakdown = 'version') over (
                partition by date, orchestration_id, platform
            )
            = 0
    )

select
    date,
    operating_system,
    campaign_token,
    campaign_name,
    version,
    sent,
    sent_optins,
    direct_open,
    influenced_open,
    reengaged,
    errors,
    update_date,
    'mep' as batch_platform,
    'campaign' as campaign_type,
    cast(null as string) as campaign_labels,
    cast(null as string) as utm_campaign,
    cast(null as string) as message_title,
    cast(null as string) as message_body,
    cast(null as int64) as targeted,
    cast(null as int64) as total_open,
    cast(null as int64) as dismissed,
    cast(null as int64) as unique_conversions,
    cast(null as int64) as total_conversions
from mep_campaigns
union all
select
    stats.date,
    stats.platform as operating_system,
    stats.orchestration_id as campaign_token,
    orchestrations.name as campaign_name,
    stats.breakdown_id as version,
    stats.sent,
    stats.sent_optin as sent_optins,
    stats.unique_direct_open as direct_open,
    stats.unique_open - stats.unique_direct_open as influenced_open,
    -- no equivalent in the CEP
    cast(null as int64) as reengaged,
    cast(null as int64) as errors,
    timestamp(stats.update_date) as update_date,
    'cep' as batch_platform,
    orchestrations.type as campaign_type,
    orchestrations.labels as campaign_labels,
    messages.utm_campaign,
    messages.title as message_title,
    messages.body as message_body,
    stats.targeted,
    stats.total_open,
    stats.dismissed,
    stats.unique_conversions,
    stats.total_conversions
from orchestrations_stats_by_version stats
left join orchestrations on stats.orchestration_id = orchestrations.orchestration_id
left join
    messages
    on stats.orchestration_id = messages.orchestration_id
    and stats.platform = messages.platform
    and coalesce(stats.breakdown_id, '') = coalesce(messages.version, '')
