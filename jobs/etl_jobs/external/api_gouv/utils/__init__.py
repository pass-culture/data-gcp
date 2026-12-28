import os

import pandas as pd
from google.cloud import bigquery

GCP_PROJECT = os.environ["GCP_PROJECT_ID"]
ENV_SHORT_NAME = os.environ["ENV_SHORT_NAME"]

# Source (int_api_gouv queue) is still built by dbt in the old europe-west1 projects.
# TO remove once dbt_run_dag is in europe-west9.
SOURCE_PROJECT = {
    "prod": "passculture-data-prod",
    "prd": "passculture-data-prod",
    "stg": "passculture-data-ehp",
    "tst": "passculture-data-ehp",
    "dev": "passculture-data-ehp",
}[ENV_SHORT_NAME]


def chunks(input_list: list, size: int):
    """Yield successive n-sized chunks from l."""
    for i in range(0, len(input_list), size):
        yield input_list[i : i + size]


def save(df: pd.DataFrame, dataset_id: str, table_name: str):
    bigquery_client = bigquery.Client()
    table_id = f"{GCP_PROJECT}.{dataset_id}.{table_name}"
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema_update_options=[
            bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
        ],
    )
    job = bigquery_client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()


def query(dataset_id: str, table_name: str, limit: int = 1000):
    query_string = f"SELECT user_id, user_full_address FROM `{SOURCE_PROJECT}.{dataset_id}.{table_name}` ORDER BY user_creation_at DESC LIMIT {limit} "
    return bigquery.Client(project=SOURCE_PROJECT).query(query_string).to_dataframe()
