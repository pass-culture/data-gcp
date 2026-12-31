SCHEDULE_DICT = {
    "algo_training_two_towers": {
        "prod": "0 12 * * 4",  # every Thursday at 12:00 PM
        "dev": "0 12 * * 2",  # every Tuesday at 12:00 PM
        "stg": "0 12 * * 3",  # every Wednesday at 12:00 PM
    },
    "algo_training_graph_embeddings": {
        "prod": "0 5 * * 4",  # every Thursday at 5:00 AM
        "stg": "0 5 * * 3",  # every Wednesday at 5:00 AM
        "dev": "0 5 * * 2",  # every Tuesday at 5:00 AM
    },
    "algo_default_deployment": "0 6 * * *",
    "artist_linkage": "0 12 * * *",
    "artist_similarity_playlist": "0 12 * * 1",
    "artist_wikidata_dump": "0 3 1 * *",  # 1st of the month at 3:00 AM
    "build_and_push_graph_retrieval_api": {
        "prod": "0 4 * * 5",  # every Friday at 4:00 AM
        "stg": "0 4 * * 4",  # every Thursday at 4:00 AM
        "dev": "0 4 * * 3",  # every Wednesday at 4:00 AM
    },
    "build_and_push_two_towers_retrieval_api": {
        "prod": "0 8 * * *",  # every day at 8:00 AM
        "dev": "0 8 * * *",  # every day at 8:00 AM
        "stg": "0 8 * * 3",  # every Wednesday at 8:00 AM
    },
    "build_and_push_semantic_retrieval_api": {
        "prod": "0 5 * * 4",  # every Thursday at 5:00 AM
        "stg": "0 5 * * 4",  # every Thursday at 5:00 AM
        "dev": "0 5 * * 4",  # every Thursday at 5:00 AM
    },
    "bigquery_archive_partition": "0 7 * * *",
    "bigquery_snapshot_backup": {
        "prod": "15 3 * * *",  # every day at 3:15 AM
        "stg": None,
        "dev": None,
    },
    "export_clickhouse_daily": {
        "prod": "0 6 * * *",  # every day at 6:00 AM
        "stg": "45 4 * * *",  # every day at 4:45 AM
        "dev": "45 4 * * *",  # every day at 4:45 AM
    },
    "export_vidoc_weekly": {
        "prod": "0 12 * * 1",  # every Monday at 12:00 PM UTC
        "stg": "0 12 * * 1",  # every Monday at 12:00 PM UTC
        "dev": "0 12 * * 1",  # every Monday at 12:00 PM UTC
    },
    "dbt_artifacts": "0 6 * * *",
    "mab_candidate_pipeline": {
        "dev": None,
        "stg": None,
        "prod": None,
    },
    "dbt_run_dag": "45 2 * * *",
    "event_linkage": {
        "prod": "0 11 * * 3",  # every Wednesday at 11:00 AM
        "stg": "0 11 * * 2",  # every Tuesday at 11:00 AM
        "dev": "0 11 * * 2",  # every Tuesday at 11:00 AM
    },
    "import_harvestr": {
        "prod": "0 3 * * *",  # every day at 3:00 AM
        "prd": "0 3 * * *",  # every day at 3:00 AM
        "stg": "0 3 * * *",  # every day at 3:00 AM
        "dev": "0 3 * * *",  # every day at 3:00 AM
        "tst": "0 3 * * *",  # every day at 3:00 AM
    },
    "import_appfollow": {
        "prod": "0 2 * * 1",
        "prd": "0 2 * * 1",
        "stg": "0 3 * * 1",
        "dev": None,
        "tst": None,
    },
    "import_applicative_database": "0 1 * * *",
    "import_intraday_firebase_data": "0 1 * * *",
    "import_titelive": "0 2 * * *",  # every day at 2:00 AM
    "link_items": {
        "prod": "0 20 * * 3",  # every Wednesday at 8:00 PM
        "stg": "0 6 * * 3",  # every Wednesday at 6:00 AM
        "dev": "0 6 * * 3",  # every Wednesday at 6:00 AM
    },
    "sync_bigquery_to_cloudsql_recommendation_tables": {
        "dev": "00 5 * * *",  # every day at 5:00 AM UTC
        "stg": "00 5 * * *",
        "prod": "00 5 * * *",
    },
    "recommendation_endpoint_monitoring": "0 8 * * *",  # every day at 8:00 AM
    "export_external_reporting": {
        "prod": "45 4 20 * *",  # every month the 20th at 4:45 AM
    },
    "finance_pricing_forecast": {
        "prod": "0 6 1 * *",  # every 1st day of the month at 6:00 AM
        "stg": None,
        "dev": None,
    },
    "item_embedding": {
        "prod": "0 4 * * *",  # every day at 4:00 AM
        "stg": "0 7 * * *",  # every day at 7:00 AM
        "dev": "0 7 * * 1",  # every Monday at 7:00 AM
    },
    "airflow_dag_metrics": "0 12 * * *",  # every day at 12:00 PM
    "purge_test_dags": {
        "dev": "0 3,18 * * *",
        "stg": "0 3,18 * * *",
        "prod": "0 3,18 * * *",
    },
    "create_semantic_db": {
        "prod": "0 12 * * *",  # every day at 12:00 PM
        "stg": "0 12 * * *",  # every day at 12:00 PM
        "dev": "0 12 * * 1",  # every Monday at 12:00 PM
    },
}


ENCRYPTED_EXPORT_DICT = {
    "20c702271b0187d039734307766eead8": {
        "dev": None,
        "stg": None,
        "prod": "0 14 5 * *",  # every 5th of the month at 2:00 PM
    },
}
