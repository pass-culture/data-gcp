SELECT
    CAST("id" AS varchar(255)) AS incident_id
    , CAST("kind" AS varchar(255)) AS kind
    , CAST("status" AS varchar(255)) AS status
    , CAST("details" ->> \'authorId\' AS varchar(255)) AS finance_incident_author_id
    , CAST("details" ->> \'createdAt\' AS timestamp) AT TIME ZONE \'UTC\' AT TIME ZONE \'Europe/Paris\' AS finance_incident_creation_date
    , CAST("venueId" AS varchar(255)) AS venue_id
FROM public.finance_incident
