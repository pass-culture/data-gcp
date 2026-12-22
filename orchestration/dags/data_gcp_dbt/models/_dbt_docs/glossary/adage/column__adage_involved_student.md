{% docs column__adage_stats_snapshot_date %} Date ADAGE statistics were imported (one snapshot a day). {% enddocs %}
{% docs column__educational_year_adage_id %} Id of the scholar year in ADAGE (12 = 2026-2027). {% enddocs %}
{% docs column__adage_stats_scholar_year %} Scholar year of the ADAGE statistics, ex: 2026-2027. {% enddocs %}
{% docs column__adage_geo_level %} Territory level of the ADAGE statistics: national, region, academy or department. {% enddocs %}
{% docs column__adage_geo_code %} Territory code in ADAGE: INSEE code for departments (75, 2A, 971), ADAGE id for academies and regions, france for national. {% enddocs %}
{% docs column__adage_geo_label %} Territory name in ADAGE, ex: PARIS. {% enddocs %}
{% docs column__adage_ministry_code %} Code of the institution's ministry of supervision in ADAGE (03 agriculture, 06 education nationale, 28 mer, 80 armees). Null on the whole-territory rows. {% enddocs %}
{% docs column__adage_ministry_label %} Name of the institution's ministry of supervision in ADAGE, ex: education_nationale. {% enddocs %}
{% docs column__adage_sector_code %} Sector of the institution in ADAGE: PU (public) or PR (private). Null on the whole-territory and whole-ministry rows. {% enddocs %}
{% docs column__adage_is_public_sector %} Whether the institution is public (true) or private (false). Null when the row covers both sectors. {% enddocs %}
{% docs column__adage_level_id %} Id of the school level (seed institutional_scholar_level). Null on the rows that cover every level. {% enddocs %}
{% docs column__adage_level_code %} Code of the school level, ex: 2NDE G-T. {% enddocs %}
{% docs column__adage_involved_students %} Number of distinct pupils engaged in at least one collective pass Culture activity in ADAGE. {% enddocs %}
{% docs column__adage_institutions %} Number of institutions with at least one engaged pupil. Null on the school level rows. {% enddocs %}
{% docs column__adage_total_involved_students %} Number of pupils eligible to the collective pass Culture. {% enddocs %}
{% docs column__adage_total_institutions %} Number of institutions eligible to the collective pass Culture. Null on the school level rows. {% enddocs %}
