SELECT
    id
    , datecreated
    , dateupdated
    , user_id
    , type
    , regexp_replace(reason, \'\\(.*?\\)\', \'(XXX)\') as reason
    , reasonCodes
    , reasonCodes_array
    , status
    , eligibility_type
    , thirdpartyid
    , CAST((
        SELECT jsonb_object_agg(item.key, item.value)
        FROM jsonb_each(CASE WHEN jsonb_typeof(content) = \'object\' THEN content END) AS item
        WHERE item.key IN (
            \'registration_datetime\', \'processed_datetime\', \'latest_modification_datetime\'
            , \'latest_user_fields_modification_datetime\', \'deletion_datetime\', \'status_updated_at\'
            , \'status\', \'state\', \'score\', \'ove_score\', \'expiry_date_score\', \'reference_data_check_score\'
            , \'reason_codes\', \'supported\', \'document_type\'
            , \'procedure_number\', \'application_number\'
            , \'source\', \'origin\', \'http_status_code\', \'error_code\', \'next_retry_at\'
            , \'activity\', \'school_type\', \'school_uai\', \'student_level\', \'department\'
            , \'address\', \'city\', \'postal_code\', \'postalCode\'
        )
    ) AS text) as result_content
FROM (
    SELECT
        CAST("id" AS varchar(255)) AS id
        , "dateCreated" AS datecreated
        , "updatedAt" AS dateupdated
        , CAST("userId" AS varchar(255)) AS user_id
        , type AS type
        , "reason" AS reason
        , "reasonCodes"[1] AS reasonCodes
        , CASE
        WHEN cardinality("reasonCodes") = 0 THEN NULL
        ELSE "reasonCodes"
        END AS reasonCodes_array
        , "status" AS status
        , "eligibilityType" AS eligibility_type
        , "thirdPartyId" AS thirdpartyid
        , CAST("resultContent" AS jsonb) as content
    FROM public.beneficiary_fraud_check
    ) AS data
