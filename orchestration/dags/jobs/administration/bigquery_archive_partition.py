import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from common.alerts.task_fail import task_fail_slack_alert
from common.config import (
    DAG_TAGS,
    DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME,
    DS_DATA_ARCHIVE_BUCKET_NAME,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.operators.kubernetes import (
    DEFAULT_CONTAINER_RESOURCES,
    CustomKubernetesPodOperator,
)
from common.utils import get_airflow_schedule

from jobs.crons import SCHEDULE_DICT

# Configurations
DAG_NAME = "bigquery_archive_partition"
MICROSERVICE_PATH = "jobs/etl_jobs/internal/bigquery_archive_partition"
TABLES = {
    "raw_tracking_firebase_events": {
        "table_id": "firebase_events",
        "dataset_id": f"raw_{ENV_SHORT_NAME}",
        "partition_column": "event_date",
        "look_back_days": {
            "dev": 30,
            "tst": 30,
            "stg": 90,
            "prod": 730,
            "prd": 730,
        }[ENV_SHORT_NAME],
        "folder": "tracking",
        "archive": ENV_SHORT_NAME in ("prod", "prd"),
        "bucket": DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME,
    },
    "int_firebase_native_event": {
        "table_id": "native_event",
        "dataset_id": f"int_firebase_{ENV_SHORT_NAME}",
        "partition_column": "event_date",
        "look_back_days": {
            "dev": 30,
            "tst": 30,
            "stg": 90,
            "prod": 365,
            "prd": 365,
        }[ENV_SHORT_NAME],
        "folder": "int_firebase",
        "archive": False,
        "bucket": DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME,
    },
    "int_firebase_native_event_flattened": {
        "table_id": "native_event_flattened",
        "dataset_id": f"int_firebase_{ENV_SHORT_NAME}",
        "partition_column": "event_date",
        "look_back_days": {
            "tst": 30,
            "dev": 30,
            "stg": 90,
            "prod": 365,
            "prd": 365,
        }[ENV_SHORT_NAME],
        "folder": "int_firebase",
        "archive": False,
        "bucket": DE_BIGQUERY_DATA_ARCHIVE_BUCKET_NAME,
    },
    "raw_api_reco_past_offer_context": {
        "table_id": "past_offer_context",
        "dataset_id": f"raw_{ENV_SHORT_NAME}",
        "partition_column": "import_date",
        "look_back_days": {
            "dev": 30,
            "tst": 30,
            "stg": 90,
            "prod": 180,
            "prd": 180,
        }[ENV_SHORT_NAME],
        "folder": "api_reco",
        "archive": ENV_SHORT_NAME in ("prod", "prd"),
        "bucket": DS_DATA_ARCHIVE_BUCKET_NAME,
    },
    "int_pcreco_past_offer_context": {
        "table_id": "past_offer_context",
        "dataset_id": f"int_pcreco_{ENV_SHORT_NAME}",
        "partition_column": "event_date",
        "look_back_days": {
            "dev": 30,
            "tst": 30,
            "stg": 90,
            "prod": 180,
            "prd": 180,
        }[ENV_SHORT_NAME],
        "folder": "api_reco",
        "archive": False,
        "bucket": DS_DATA_ARCHIVE_BUCKET_NAME,
    },
}

default_dag_args = {
    "start_date": datetime(2020, 12, 21),
    "retries": 1,
    "on_failure_callback": task_fail_slack_alert,
    "retry_delay": timedelta(minutes=5),
    "project_id": GCP_PROJECT_ID,
}

dag = DAG(
    DAG_NAME,
    default_args=default_dag_args,
    schedule=get_airflow_schedule(SCHEDULE_DICT.get(DAG_NAME, None)),
    catchup=False,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME in ("prod", "prd") else "master",
            type="string",
        ),
        "limit": Param(
            default=30,
            type="integer",
        ),
    },
    tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
)

tasks = []
for job_name, config in TABLES.items():
    config = json.dumps(config)
    export_old_partitions_to_gcs = CustomKubernetesPodOperator(
        task_id=f"export_old_partitions_to_gcs_{job_name}",
        orchestration_mode="celery",
        queue="k8s-watcher",
        runtime_mode="gitsynced",
        runtime_branch="{{ params.branch }}",
        runtime_image="py310",
        runtime_image_tag="v1",
        microservice_path=MICROSERVICE_PATH,
        service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-admin",
        # Single quotes keep the JSON config as one shell word (gitsynced runs via sh -c).
        arguments=[
            "main.py",
            "--config",
            f"'{config}'",
            "--limit",
            "{{ params.limit }}",
        ],
        container_resources=DEFAULT_CONTAINER_RESOURCES,
        dag=dag,
    )
    tasks.append(export_old_partitions_to_gcs)
