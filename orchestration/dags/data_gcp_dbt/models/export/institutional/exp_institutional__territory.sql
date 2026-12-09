{#
    The 116 pages (fiches) of the Portraits de territoire: France, 13
    metropolitan regions, 5 overseas regions (one page each, level drom), 96
    metropolitan departments and one page for the overseas collectivities.
    Read by the site for its routes, breadcrumb, zone selector and maps
    (territoires.json).
#}
{% set label_in = portraits_label_in() %}

with
    departments as (
        select
            num_dep as department_code,
            replace(dep_name, "'", "’") as department_name,
            lpad(cast(cast(region_code as int64) as string), 2, "0") as region_code,
            replace(region_name, "'", "’") as region_name,
            {{ territory_group("num_dep") }} as territory_group
        from {{ source("seed", "region_department") }}
        where num_dep != "20"
    ),

    territories as (
        select
            "FR" as territory_code,
            "country" as territory_level,
            "France" as label,
            cast(null as string) as parent_code,
            cast(null as string) as insee_code
        union all
        select distinct
            concat("R", region_code) as territory_code,
            if(territory_group = "DROM", "drom", "region") as territory_level,
            region_name as label,
            "FR" as parent_code,
            region_code as insee_code
        from departments
        where territory_group in ("METRO", "DROM")
        union all
        select
            concat("D", department_code) as territory_code,
            "department" as territory_level,
            department_name as label,
            concat("R", region_code) as parent_code,
            department_code as insee_code
        from departments
        where territory_group = "METRO"
        union all
        select
            "COM" as territory_code,
            "com" as territory_level,
            "Collectivités d’outre-mer" as label,
            "FR" as parent_code,
            cast(null as string) as insee_code
    ),

    named as (
        select
            *,
            -- lowercase ASCII, words joined by "-": rhone, cote-d-or
            trim(
                regexp_replace(
                    regexp_replace(normalize(lower(label), nfd), r"\p{M}", ""),
                    r"[^a-z0-9]+",
                    "-"
                ),
                "-"
            ) as slug,
            -- sort key without accents, so that Île-de-France sorts as I
            regexp_replace(normalize(lower(label), nfd), r"\p{M}", "") as sort_key
        from territories
    ),

    children as (
        select
            parent_code,
            array_agg(
                territory_code
                order by
                    case
                        territory_level
                        when "region"
                        then 1
                        when "drom"
                        then 2
                        when "com"
                        then 3
                        else 0
                    end,
                    -- departments by code, regions by name
                    if(territory_level = "department", territory_code, sort_key)
            ) as children_codes
        from named
        where parent_code is not null
        group by parent_code
    )

select
    named.territory_code,
    named.territory_level,
    named.slug,
    named.label,
    case
        named.territory_code
        {% for code, phrase in label_in.items() %}
            when "{{ code }}" then "{{ phrase }}"
        {% endfor %}
    end as label_in,
    named.parent_code,
    coalesce(children.children_codes, []) as children_codes,
    named.insee_code
from named
left join children on named.territory_code = children.parent_code
