import os
from enum import Enum

from airflow import configuration
from common.access_gcp_secrets import access_secret_data
from pydantic import BaseModel, ConfigDict

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "passculture-data-ehp")
ENV_SHORT_NAME = os.environ.get("ENV_SHORT_NAME", "dev")
DAG_FOLDER = os.environ.get("DAG_FOLDER", "dags/")
LOCAL_ENV = os.environ.get("LOCAL_ENV", None)


def _default_environment_name() -> str:
    """Return the full environment name based on the short name."""
    if GCP_PROJECT_ID.startswith("pc-data-"):
        return {
            "tst": "tst",
            "stg": "stg",
            "prd": "prd",
        }[ENV_SHORT_NAME]
    return {
        "dev": "development",
        "stg": "staging",
        "prod": "production",
    }[ENV_SHORT_NAME]


ENVIRONMENT_NAME = os.environ.get("ENVIRONMENT_NAME", _default_environment_name())


def _default_airflow_uri() -> str:
    """Airflow web host."""
    if GCP_PROJECT_ID.startswith("pc-data-"):
        return {
            "tst": "airflow.tst.data.passculture.team",
            "stg": "airflow.stg.data.passculture.team",
            "prd": "airflow.prd.data.passculture.team",
        }[ENV_SHORT_NAME]
    return {
        "dev": "airflow-dev.data.ehp.passculture.team",
        "stg": "airflow-stg.data.ehp.passculture.team",
        "prod": "airflow.data.passculture.team",
    }[ENV_SHORT_NAME]


AIRFLOW_URI = os.environ.get("AIRFLOW_URI", _default_airflow_uri())


def _default_gcs_airflow_bucket() -> str:
    if GCP_PROJECT_ID.startswith("pc-data-"):
        return f"airflow-data-bucket-eu-{ENV_SHORT_NAME}"
    return f"airflow-data-bucket-{ENV_SHORT_NAME}"


GCS_AIRFLOW_BUCKET = os.environ.get("GCS_BUCKET", _default_gcs_airflow_bucket())


def _default_airflow_namespace() -> str:
    """Return the Kubernetes namespace used by Airflow pods.
    This function will be removed once all projects are migrated to the new namespace.
    """

    if GCP_PROJECT_ID.startswith("pc-data-"):
        return f"airflow-dags-rcs-{ENV_SHORT_NAME}"

    return f"airflow-{ENVIRONMENT_NAME}"


AIRFLOW_NAMESPACE = os.environ.get("AIRFLOW_NAMESPACE", _default_airflow_namespace())

SSH_USER = os.environ.get("SSH_USER", "airflow")

# ComputeEngineSSHHook.get_conn() retries both transient SSHExceptions and 412
# PRECONDITION FAILED errors (a fingerprint race on the instance's "ssh-keys"
# metadata write) through this single counter, with a random 0-10s backoff
# per attempt. The default of 10 is tuned for a normal SSH connect and is too
# low when several concurrent tasks push keys to the same shared instance.
SSH_HOOK_MAX_RETRIES = int(os.environ.get("SSH_HOOK_MAX_RETRIES", "20"))

GCP_REGION = "europe-west1"
GCE_ZONE = "europe-west1-b"


def _vm_jobs_base_uri() -> str | None:
    """Where VM jobs publish their status for the deferrable GCS monitor: the
    ``vm_jobs/`` prefix of the Airflow remote logs bucket ([logging]
    remote_base_log_folder), or the VM_JOBS_BASE_URI env var. None without remote
    logging (local runs): the GCS monitor is then unavailable."""
    override = os.environ.get("VM_JOBS_BASE_URI")
    if override:
        return override.rstrip("/")
    try:
        folder = configuration.get("logging", "remote_base_log_folder", fallback="")
    except Exception:
        folder = ""
    if folder and folder.startswith("gs://"):
        return f"{folder.rstrip('/')}/vm_jobs"
    return None


VM_JOBS_BASE_URI = _vm_jobs_base_uri()
# Default monitor of deferrable SSHGCEOperator jobs: "gcs" (status published to
# VM_JOBS_BASE_URI by the VM, read from GCS) or "ssh" (status read over SSH by the
# triggerer). Falls back to "ssh" when VM_JOBS_BASE_URI is unavailable (local runs).
DEFERRABLE_MONITOR = os.environ.get(
    "DEFERRABLE_MONITOR", "gcs" if VM_JOBS_BASE_URI else "ssh"
)
# Region of our BigQuery datasets: the new datacenter (pc-data-* projects) is in Paris.
BIGQUERY_LOCATION = (
    "europe-west9" if GCP_PROJECT_ID.startswith("pc-data-") else GCP_REGION
)

GCE_SA = os.environ.get("GCE_SA", f"algo-training-{ENV_SHORT_NAME}")


def _default_etl_impersonation_sa() -> str | None:
    if GCP_PROJECT_ID.startswith("pc-data-"):
        return f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-etl@{GCP_PROJECT_ID}.iam.gserviceaccount.com"
    return None


ETL_IMPERSONATION_SA = (
    os.environ.get("ETL_IMPERSONATION_SA") or _default_etl_impersonation_sa()
)

DEPLOYMENT_TAG = os.environ.get(
    "DEPLOYMENT_TAG", os.environ.get("LOCAL_TAG", "airflow-local")
)

GCE_BASE_PREFIX = f"{DEPLOYMENT_TAG}-{ENV_SHORT_NAME}"

GCE_TRAINING_INSTANCE = os.environ.get("GCE_TRAINING_INSTANCE", "algo-training-dev")
MLFLOW_BUCKET_NAME = os.environ.get("MLFLOW_BUCKET_NAME", "mlflow-bucket-ehp")
ML_BUCKET_TEMP = os.environ.get(
    "ML_BUCKET_TEMP", f"data-bucket-ml-temp-{ENV_SHORT_NAME}"
)
if ENV_SHORT_NAME not in ("prod", "prd"):
    MLFLOW_URL = "https://mlflow.staging.passculture.team/"
else:
    MLFLOW_URL = "https://mlflow.passculture.team/"


APPLICATIVE_EXTERNAL_CONNECTION_IDS_EU9 = {
    "tst": "pc-backend-tst.europe-west9.pcapi-tst-pg-pcapi-tst-eu9-ba7a837d689180e6-replica-big-query-eu9-ro",
    "stg": "pc-backend-stg.europe-west9.pcapi-stg-pg-pcapi-stg-eu9-2d4e3ae70a0de694-replica-big-query-eu9-ro",
    "prd": "pc-backend-prd.europe-west9.pcapi-prd-pg-pcapi-prd-eu9-6fe63f35e1982039-replica-big-query-eu9-ro",
}


def _default_applicative_connection_id() -> str:
    """Return the applicative replica connection depending on the datacenter.
    This function will be removed once all projects are migrated to the new datacenter.
    """
    if (
        GCP_PROJECT_ID.startswith("pc-data-")
        and ENV_SHORT_NAME in APPLICATIVE_EXTERNAL_CONNECTION_IDS_EU9
    ):
        return APPLICATIVE_EXTERNAL_CONNECTION_IDS_EU9[ENV_SHORT_NAME]
    return os.environ.get(
        "APPLICATIVE_EXTERNAL_CONNECTION_ID",
        "pc-backend-tst.europe-west1.pcapi-tst-pg-pcapi-tst-eu9-c324f1845dc3a220-replica-big-query-eu1-ro",
    )


APPLICATIVE_EXTERNAL_CONNECTION_ID = _default_applicative_connection_id()

METABASE_EXTERNAL_CONNECTION_IDS_EU9 = {
    "stg": "pc-data-stg.europe-west9.cloudsql-metabase-analytics-stg-replica-bigquery-eu9",
    "prd": "pc-data-prd.europe-west9.cloudsql-metabase-analytics-prd-replica-bigquery-eu9",
}


def _default_metabase_connection_id() -> str:
    """Return the Metabase replica connection depending on the datacenter.
    This function will be removed once all projects are migrated to the new datacenter.
    """
    if (
        GCP_PROJECT_ID.startswith("pc-data-")
        and ENV_SHORT_NAME in METABASE_EXTERNAL_CONNECTION_IDS_EU9
    ):
        return METABASE_EXTERNAL_CONNECTION_IDS_EU9[ENV_SHORT_NAME]
    return os.environ.get("METABASE_EXTERNAL_CONNECTION_ID", "")


METABASE_EXTERNAL_CONNECTION_ID = _default_metabase_connection_id()

DATA_GCS_BUCKET_NAME = os.environ.get(
    "DATA_GCS_BUCKET_NAME", f"data-bucket-{ENV_SHORT_NAME}"
)

DE_DATALAKE_BUCKET_NAME = f"de-lake-{ENV_SHORT_NAME}"

DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME = os.environ.get(
    "DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME", f"de-bigquery-data-archive-{ENV_SHORT_NAME}"
)
DE_BIGQUERY_DATA_IMPORT_BUCKET_NAME = os.environ.get(
    "DE_BIGQUERY_DATA_IMPORT_BUCKET_NAME",
    f"de-bigquery-data-import-eu-{ENV_SHORT_NAME}"
    if GCP_PROJECT_ID.startswith("pc-data-")
    else f"de-bigquery-data-import-{ENV_SHORT_NAME}",
)
DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME = os.environ.get(
    "DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME", f"de-bigquery-data-export-{ENV_SHORT_NAME}"
)
DS_DATA_ARCHIVE_BUCKET_NAME = os.environ.get(
    "DS_DATA_ARCHIVE_BUCKET_NAME", f"ds-data-archive-{ENV_SHORT_NAME}"
)
DE_BIGQUERY_TMP_BACKUP_BUCKET_NAME = os.environ.get(
    "DE_BIGQUERY_TMP_BACKUP_BUCKET_NAME",
    f"de-bigquery-data-tmp-backup-{ENV_SHORT_NAME}",
)


if ENV_SHORT_NAME in ("prod", "prd"):
    ELEMENTARY_REPORT_URL = (
        "https://dataquality.prd.data.passculture.team/#/report/dashboard"
    )
else:
    ELEMENTARY_REPORT_URL = None

# BQ Datasets
# TODO: Move this in a special file + construct as fstring and not env variables
BIGQUERY_SANDBOX_DATASET = os.environ.get(
    "BIGQUERY_SANDBOX_DATASET", f"sandbox_{ENV_SHORT_NAME}"
)
BIGQUERY_RAW_DATASET = os.environ.get("BIGQUERY_RAW_DATASET", f"raw_{ENV_SHORT_NAME}")
BIGQUERY_INT_RAW_DATASET = os.environ.get(
    "BIGQUERY_INT_RAW_DATASET", f"int_raw_{ENV_SHORT_NAME}"
)
BIGQUERY_SEED_DATASET = os.environ.get(
    "BIGQUERY_SEED_DATASET", f"seed_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_API_GOUV_DATASET = os.environ.get(
    "BIGQUERY_INT_API_GOUV_DATASET", f"int_api_gouv_{ENV_SHORT_NAME}"
)
BIGQUERY_HISTORY_DATASET = os.environ.get(
    "BIGQUERY_HISTORY_DATASET", f"history_{ENV_SHORT_NAME}"
)
BIGQUERY_ANALYTICS_DATASET = os.environ.get(
    "BIGQUERY_ANALYTICS_DATASET", f"analytics_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_APPLICATIVE_DATASET = os.environ.get(
    "BIGQUERY_INT_APPLICATIVE_DATASET", f"int_applicative_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_GLOBAL_DATASET = os.environ.get(
    "BIGQUERY_INT_GLOBAL_DATASET", f"int_global_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_FIREBASE_DATASET = os.environ.get(
    "BIGQUERY_INT_FIREBASE_DATASET", f"int_firebase_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_GEOLOCATION_DATASET = os.environ.get(
    "BIGQUERY_INT_GEOLOCATION_DATASET", f"int_geo_{ENV_SHORT_NAME}"
)
BIGQUERY_INT_BREVO_DATASET = os.environ.get(
    "BIGQUERY_INT_BREVO_DATASET", f"int_brevo_{ENV_SHORT_NAME}"
)
BIGQUERY_BACKEND_DATASET = os.environ.get(
    "BIGQUERY_BACKEND_DATASET", f"backend_{ENV_SHORT_NAME}"
)

# ML
BIGQUERY_ML_INPUT_DATASET = f"ml_input_{ENV_SHORT_NAME}"
BIGQUERY_ML_COMPLIANCE_DATASET = f"ml_compliance_{ENV_SHORT_NAME}"
BIGQUERY_ML_FEATURES_DATASET = f"ml_feat_{ENV_SHORT_NAME}"
BIGQUERY_ML_GRAPH_RECOMMENDATION_DATASET = f"ml_graph_recommendation_{ENV_SHORT_NAME}"
BIGQUERY_ML_LINKAGE_DATASET = f"ml_linkage_{ENV_SHORT_NAME}"
BIGQUERY_ML_METADATA_DATASET = f"ml_metadata_{ENV_SHORT_NAME}"
BIGQUERY_ML_OFFER_CATEGORIZATION_DATASET = f"ml_offer_categorization_{ENV_SHORT_NAME}"
BIGQUERY_ML_PREPROCESSING_DATASET = f"ml_preproc_{ENV_SHORT_NAME}"
BIGQUERY_ML_RECOMMENDATION_DATASET = f"ml_reco_{ENV_SHORT_NAME}"
BIGQUERY_ML_RETRIEVAL_DATASET = f"ml_retrieval_{ENV_SHORT_NAME}"
BIGQUERY_ML_SEMANTIC_EMBEDDING_DATASET = f"ml_semantic_embedding_{ENV_SHORT_NAME}"
BIGQUERY_INT_RAW_DATASET = os.environ.get(
    "BIGQUERY_INT_RAW_DATASET", f"int_raw_{ENV_SHORT_NAME}"
)


BIGQUERY_TMP_DATASET = os.environ.get("BIGQUERY_TMP_DATASET", f"tmp_{ENV_SHORT_NAME}")

APPLICATIVE_PREFIX = "applicative_database_"


if LOCAL_ENV is not None:
    PATH_TO_DBT_PROJECT = "/opt/airflow/dags/data_gcp_dbt"
else:
    PATH_TO_DBT_PROJECT = f"{DAG_FOLDER}/data_gcp_dbt".replace("//", "/")

if LOCAL_ENV is not None:
    PATH_TO_DBT_TARGET = "/opt/airflow/dags/data_gcp_dbt/target"
else:
    PATH_TO_DBT_TARGET = os.environ.get(
        "DBT_TARGET_PATH", "/opt/airflow/dags/data_gcp_dbt/target"
    )
EXCLUDED_TAGS = ["sandbox", "weekly", "monthly"]

USE_INTERNAL_IP = False if LOCAL_ENV is not None else True

SLACK_TOKEN_DATA_QUALITY = access_secret_data(GCP_PROJECT_ID, "slack-token-elementary")
SLACK_CHANNEL_DATA_QUALITY = "alertes-data-quality"
EXTERNAL_REPORTING_DRIVE_URL = access_secret_data(
    GCP_PROJECT_ID, "external_reporting_drive_url"
)


CPU_INSTANCES_TYPES = {
    "standard": [
        "n1-standard-1",
        "n1-standard-2",
        "n1-standard-4",
        "n1-standard-8",
        "n1-standard-16",
        "n1-standard-32",
        "n1-standard-64",
        "n1-standard-96",
    ],
    "highmem": [
        "n1-highmem-2",
        "n1-highmem-4",
        "n1-highmem-8",
        "n1-highmem-16",
        "n1-highmem-32",
        "n1-highmem-64",
        "n1-highmem-96",
    ],
    "highcpu": [
        "n1-highcpu-2",
        "n1-highcpu-4",
        "n1-highcpu-8",
        "n1-highcpu-16",
        "n1-highcpu-32",
        "n1-highcpu-64",
        "n1-highcpu-96",
    ],
    "gpu-g2": [
        "g2-standard-4",
        "g2-standard-8",
        "g2-standard-12",
        "g2-standard-16",
        "g2-standard-24",
        "g2-standard-32",
        "g2-standard-48",
        "g2-standard-96",
    ],
}


GPU_INSTANCES_TYPES = {
    "name": [
        "nvidia-tesla-t4",
        "nvidia-l4",
        "nvidia-tesla-p4",
        "nvidia-tesla-p100",
        "nvidia-tesla-v100",
        "nvidia-tesla-a100",
    ],
    "count": [0, 1, 2, 4],
}

INSTANCES_TYPES = {"cpu": CPU_INSTANCES_TYPES, "gpu": GPU_INSTANCES_TYPES}

STOP_UPON_FAILURE_LABELS = ["long_ml"]
GCE_ZONES = [
    "europe-west1-b",
    "europe-west1-c",
    "europe-west1-d",
]  # Zones with GPUs and with lower CO2 emissions in europe-west1 (required to be in the proper VPC)


class DAG_TAGS(Enum):
    DS = "DS"
    DE = "DE"
    VM = "VM"
    POD = "POD"
    DBT = "DBT"
    INCREMENTAL = "INCREMENTAL"
    POC = "POC"
    DRAGNDROP = "DRAG_&_DROP"


# UV Version
UV_VERSION = "0.11.5"

ENV_EMOJI = {
    "prod": ":volcano: *PROD* :volcano:",
    "prd": ":volcano: *PROD* :volcano:",
    "stg": ":fire: *STAGING* :fire:",
    "dev": ":snowflake: *DEV* :snowflake:",
    "tst": ":snowflake: *DEV* :snowflake:",
}


def get_env_emoji():
    base_url = configuration.get("webserver", "BASE_URL")
    base_emoji = ENV_EMOJI[ENV_SHORT_NAME]
    if LOCAL_ENV:
        return "**Local Environment**"
    if "localhost" in base_url:
        return f"{base_emoji} (k8s)"
    return base_emoji


def get_airflow_uri():
    base_url = configuration.get("webserver", "BASE_URL")
    if LOCAL_ENV:
        return base_url
    if "localhost" in base_url:
        return f"https://{AIRFLOW_URI}"
    return base_url


### Dag Config


class DagBaseConfig(BaseModel):
    model_config = ConfigDict(
        frozen=True, validate_default=True, strict=True, extra="forbid"
    )
