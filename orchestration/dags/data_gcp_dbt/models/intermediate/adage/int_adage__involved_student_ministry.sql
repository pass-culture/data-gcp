with
    raw_stats as (
        select
            ministry_code,
            ministry_label,
            sector_code,
            involved_students,
            institutions,
            total_involved_students,
            total_institutions,
            metric_key as adage_geo_label,
            level as level_id,
            date(execution_date) as snapshot_date,
            safe_cast(educational_year_adage_id as int64) as educational_year_adage_id,
            case
                metric_name
                when "france"
                then "national"
                when "regions"
                then "region"
                when "academies"
                then "academy"
                when "departements"
                then "department"
            end as adage_geo_level,
            -- ADAGE pads department codes to 3 characters: 075 -> 75, 02A -> 2A.
            case
                when metric_name = "departements" and starts_with(metric_id, "0")
                then substr(metric_id, 2)
                else metric_id
            end as adage_geo_code
        from {{ source("raw_eu9", "adage_involved_student_ministry") }}
        -- The France block already holds the national figures.
        where metric_name = "france" or lower(metric_id) != "total"
    )

select
    raw_stats.snapshot_date,
    raw_stats.educational_year_adage_id,
    educational_year.educational_year_id,
    educational_year.scholar_year,
    raw_stats.adage_geo_level,
    raw_stats.adage_geo_code,
    raw_stats.adage_geo_label,
    raw_stats.ministry_code,
    raw_stats.ministry_label,
    raw_stats.sector_code,
    raw_stats.level_id,
    scholar_level.n_ms4_cod as level_code,
    raw_stats.involved_students,
    raw_stats.institutions,
    raw_stats.total_involved_students,
    raw_stats.total_institutions,
    case
        raw_stats.sector_code when "PU" then true when "PR" then false
    end as is_public_sector
from raw_stats
left join
    {{ source("raw", "applicative_database_educational_year") }} as educational_year
    on safe_cast(educational_year.adage_id as int64)
    = raw_stats.educational_year_adage_id
left join
    {{ source("seed", "institutional_scholar_level") }} as scholar_level
    on raw_stats.level_id = scholar_level.n_ms4_id
-- ADAGE sends every ministry x sector pair, empty ones included.
where
    coalesce(
        raw_stats.involved_students,
        raw_stats.institutions,
        raw_stats.total_involved_students,
        raw_stats.total_institutions
    )
    is not null
