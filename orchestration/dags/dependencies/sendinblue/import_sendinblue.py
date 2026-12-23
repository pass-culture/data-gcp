from common.config import ENV_SHORT_NAME

SQL_PATH = "dependencies/sendinblue/sql"

# dbt tables (analytics, int_firebase) are still built in the old europe-west1 projects.
# TO remove once dbt_run_dag is in europe-west9.
_LEGACY_PROJECT, _LEGACY_SUFFIX = {
    "prod": ("passculture-data-prod", "prod"),
    "prd": ("passculture-data-prod", "prod"),
    "stg": ("passculture-data-ehp", "stg"),
    "tst": ("passculture-data-ehp", "dev"),
    "dev": ("passculture-data-ehp", "dev"),
}[ENV_SHORT_NAME]
LEGACY_DBT_PARAMS = {
    "legacy_analytics_dataset": f"{_LEGACY_PROJECT}.analytics_{_LEGACY_SUFFIX}",
    "legacy_int_firebase_dataset": f"{_LEGACY_PROJECT}.int_firebase_{_LEGACY_SUFFIX}",
}

raw_tables = {
    "sendinblue_transactional_raw": {
        "sql": f"{SQL_PATH}/raw/sendinblue_transactional.sql",
        "destination_dataset": "{{ bigquery_raw_dataset }}",
        "destination_table": "sendinblue_transactional${{ yyyymmdd(ds) }}",
        "time_partitioning": {"field": "execution_date"},
    },
}

clean_tables = {
    "sendinblue_transactional_clean": {
        "sql": f"{SQL_PATH}/clean/sendinblue_transactional.sql",
        "destination_dataset": "{{ bigquery_int_brevo_dataset }}",
        "destination_table": "sendinblue_transactional${{ yyyymmdd(ds) }}",
        "time_partitioning": {"field": "update_date"},
    },
}


analytics_tables = {
    "sendinblue_newsletters_performance": {
        "sql": f"{SQL_PATH}/analytics/sendinblue_newsletters_performance.sql",
        "destination_dataset": "{{ bigquery_analytics_dataset }}",
        "destination_table": "sendinblue_newsletters_performance",
        "params": LEGACY_DBT_PARAMS,
    },
    "sendinblue_transactional_performance": {
        "sql": f"{SQL_PATH}/analytics/sendinblue_transactional_performance.sql",
        "destination_dataset": "{{ bigquery_analytics_dataset }}",
        "destination_table": "sendinblue_transactional_performance",
        "params": LEGACY_DBT_PARAMS,
    },
}
