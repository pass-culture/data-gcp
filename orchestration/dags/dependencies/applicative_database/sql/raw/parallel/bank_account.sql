SELECT
    "isActive" AS is_active
    ,CAST("id" AS VARCHAR(255)) AS bank_account_id
    ,CAST("label" AS VARCHAR(255)) AS bank_account_label
    ,CAST("offererId" AS VARCHAR(255)) AS offerer_id
    ,LEFT(clean_iban, 2) AS iban_country_code
    ,CASE WHEN LEFT(clean_iban, 2) IN (\'FR\', \'MC\') THEN SUBSTRING(clean_iban, 5, 5) END AS iban_bank_code
    ,CASE WHEN LEFT(clean_iban, 2) IN (\'FR\', \'MC\') THEN SUBSTRING(clean_iban, 10, 5) END AS iban_branch_code
    ,ENCODE(SHA256(clean_iban::bytea), \'hex\') AS iban_hash
    ,CAST("dsApplicationId" AS VARCHAR(255)) AS ds_application_id
    ,CAST("status" AS VARCHAR(255)) AS status
    ,"dateCreated" AT TIME ZONE \'UTC\' AT TIME ZONE \'Europe/Paris\'  AS date_created
FROM (
    SELECT *, UPPER(REGEXP_REPLACE("iban", \'[[:space:]]\', \'\', \'g\')) AS clean_iban
    FROM public.bank_account
) AS bank_account
