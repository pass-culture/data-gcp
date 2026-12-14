"""Manual export of the observatory site files (dev and stg)."""

import datetime

from airflow import DAG
from airflow.models import Param
from common.callback import on_failure_base_callback
from common.config import (
    DAG_TAGS,
    DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.operators.kubernetes import (
    DEFAULT_CONTAINER_RESOURCES,
    CustomKubernetesPodOperator,
)

DAG_NAME = "export_observatory"
MICROSERVICE_PATH = "jobs/etl_jobs/internal/export_observatory"
SITE_BUCKETS = {
    "dev": "de-bigquery-observatory-export-eu-tst",
    "stg": "de-bigquery-observatory-export-eu-stg",
    "prod": "de-bigquery-observatory-export-eu-prd",
}
# Legacy infra (passculture-data-*) until the move to pc-data-*: the shared
# export bucket, which Airflow already writes to, in an observatory folder
IS_NEW_INFRA = GCP_PROJECT_ID.startswith("pc-data-")
SITE_BUCKET = (
    SITE_BUCKETS.get(ENV_SHORT_NAME, "")
    if IS_NEW_INFRA
    else DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME
)
SITE_PREFIX = "" if IS_NEW_INFRA else "observatory"
ENABLED_ENVS = ("dev", "stg")

LAST_MONTH = (
    "{{ params.last_month or "
    "macros.ds_format(macros.ds_add(ds[:8] ~ '01', -1), '%Y-%m-%d', '%Y-%m') }}"
)

default_dag_args = {
    "start_date": datetime.datetime(2026, 12, 1),
    "retries": 0,
    "project_id": GCP_PROJECT_ID,
    "on_failure_callback": on_failure_base_callback,
}

if ENV_SHORT_NAME in ENABLED_ENVS:
    with DAG(
        DAG_NAME,
        default_args=default_dag_args,
        description="Export the observatory site JSON files to GCS",
        schedule=None,
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=datetime.timedelta(minutes=30),
        tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
        params={
            "branch": Param(default="master", type="string"),
            "last_month": Param(
                default="",
                type="string",
                pattern="^([0-9]{4}-[0-9]{2})?$",
                description="YYYY-MM, empty for the month before the run date",
            ),
            "bucket": Param(default=SITE_BUCKET, type="string"),
            "prefix": Param(
                default=SITE_PREFIX,
                type="string",
                description="Folder in the bucket, empty for its root",
            ),
            "codes": Param(
                default="",
                type="string",
                description="Space separated pages (FR R84 D69), empty for all",
            ),
        },
    ) as dag:
        CustomKubernetesPodOperator(
            task_id="export_observatory",
            orchestration_mode="celery",
            queue="k8s-watcher",
            runtime_mode="gitsynced",
            runtime_branch="{{ params.branch }}",
            runtime_image="py313",
            runtime_image_tag="v1",
            microservice_path=MICROSERVICE_PATH,
            service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-etl",
            arguments=[
                "main.py",
                "--project",
                GCP_PROJECT_ID,
                "--dataset",
                f"export_observatory_{ENV_SHORT_NAME}",
                "--last-month",
                LAST_MONTH,
                "--bucket",
                "{{ params.bucket }}",
                "--prefix",
                "'{{ params.prefix }}'",
                "--codes",
                "'{{ params.codes }}'",
            ],
            container_resources=DEFAULT_CONTAINER_RESOURCES,
        )
