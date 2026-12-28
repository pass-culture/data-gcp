import os

from google.auth.exceptions import DefaultCredentialsError
from google.cloud import secretmanager

GCP_PROJECT = os.environ.get("PROJECT_NAME")
ENV_SHORT_NAME = os.environ["ENV_SHORT_NAME"]

# Raw tables (siret_data) live in the new europe-west9 projects.
BIGQUERY_RAW_DATASET = {
    "prod": "pc-data-prd.raw_prd",
    "prd": "pc-data-prd.raw_prd",
    "stg": "pc-data-stg.raw_stg",
    "tst": "pc-data-tst.raw_tst",
    "dev": "pc-data-tst.raw_tst",
}[ENV_SHORT_NAME]

# int_raw tables (venue) are still built by dbt in the old europe-west1 projects.
# TO remove once dbt_run_dag is in europe-west9.
BIGQUERY_INT_RAW_DATASET = {
    "prod": "passculture-data-prod.int_raw_prod",
    "prd": "passculture-data-prod.int_raw_prod",
    "stg": "passculture-data-ehp.int_raw_stg",
    "tst": "passculture-data-ehp.int_raw_dev",
    "dev": "passculture-data-ehp.int_raw_dev",
}[ENV_SHORT_NAME]
BUCKET_NAME = f"data-bucket-{ENV_SHORT_NAME}"


def access_secret_data(project_id, secret_id, version_id="latest", default=None):
    try:
        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{project_id}/secrets/{secret_id}/versions/{version_id}"
        response = client.access_secret_version(request={"name": name})
        return response.payload.data.decode("UTF-8")
    except DefaultCredentialsError:
        return default
