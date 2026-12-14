import datetime

from airflow import DAG
from airflow.models import Param
from common import macros
from common.alerts.task_fail import task_fail_slack_alert
from common.config import (
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
    GCS_AIRFLOW_BUCKET,
)
from common.operators.kubernetes import CustomKubernetesPodOperator
from common.utils import (
    get_airflow_schedule,
)
from kubernetes.client import V1ResourceRequirements

DAG_NAME = "metabase-dbt"
MICROSERVICE_PATH = "jobs/etl_jobs/external/metabase-dbt"
# The dbt manifest is loaded in memory: above the default 1Gi limit.
CONTAINER_RESOURCES = V1ResourceRequirements(
    requests={"cpu": "0.5", "memory": "1Gi"},
    limits={"cpu": "1", "memory": "3Gi"},
)

default_dag_args = {
    "start_date": datetime.datetime(2020, 12, 21),
    "retries": 0,
    "on_failure_callback": task_fail_slack_alert,
    "retry_delay": datetime.timedelta(minutes=5),
    "project_id": GCP_PROJECT_ID,
}

with DAG(
    DAG_NAME,
    default_args=default_dag_args,
    description="Import metabase tables from CloudSQL & archive old cards",
    schedule=get_airflow_schedule("0 */6 * * 1-5")
    if ENV_SHORT_NAME in ("prod", "prd")
    else None,
    catchup=False,
    dagrun_timeout=datetime.timedelta(minutes=120),
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME in ("prod", "prd") else "master",
            type="string",
        ),
        "airflow_bucket_name": Param(
            default=GCS_AIRFLOW_BUCKET,
            type="string",
        ),
        "exposure_dataset_name": Param(
            default=f"int_metabase_{ENV_SHORT_NAME}",
            type="string",
        ),
        "exposure_table_name": Param(
            default="internal_dbt_exposure",
            type="string",
        ),
    },
    tags=[DAG_TAGS.POD.value, DAG_TAGS.DE.value],
) as dag:
    kpo_common = dict(
        orchestration_mode="celery",
        queue="k8s-watcher",
        runtime_mode="gitsynced",
        runtime_branch="{{ params.branch }}",
        runtime_image="py313",
        runtime_image_tag="v1",
        microservice_path=MICROSERVICE_PATH,
        service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-admin",
        env_vars={"PROJECT_NAME": GCP_PROJECT_ID},
        container_resources=CONTAINER_RESOURCES,
    )

    export_models_to_metabase = CustomKubernetesPodOperator(
        task_id="export_models_to_metabase",
        arguments=[
            "main.py",
            "export-models",
            "--airflow-bucket-name",
            "{{ params.airflow_bucket_name }}",
        ],
        **kpo_common,
    )

    export_exposures_to_airflow = CustomKubernetesPodOperator(
        task_id="export_exposures_to_airflow",
        arguments=[
            "main.py",
            "export-exposures",
            "--airflow-bucket-name",
            "{{ params.airflow_bucket_name }}",
            "--exposure-dataset-name",
            "{{ params.exposure_dataset_name }}",
            "--exposure-table-name",
            "{{ params.exposure_table_name }}",
        ],
        **kpo_common,
    )

    export_models_to_metabase >> export_exposures_to_airflow
