import datetime

from airflow import DAG
from airflow.models import Param
from common import macros
from common.alerts.task_fail import task_fail_slack_alert
from common.config import (
    BIGQUERY_RAW_DATASET,
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.operators.kubernetes import (
    DEFAULT_CONTAINER_RESOURCES,
    CustomKubernetesPodOperator,
)
from common.utils import (
    get_airflow_schedule,
)

DAG_NAME = "metabase_governance"
MICROSERVICE_PATH = "jobs/etl_jobs/external/metabase-governance"

default_dag_args = {
    "start_date": datetime.datetime(2020, 12, 21),
    "retries": 1,
    "on_failure_callback": task_fail_slack_alert,
    "retry_delay": datetime.timedelta(minutes=5),
    "project_id": GCP_PROJECT_ID,
}

with DAG(
    DAG_NAME,
    default_args=default_dag_args,
    description="Import metabase tables from CloudSQL & archive old cards",
    schedule=get_airflow_schedule("00 08 * * *")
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
        "taxonomy_source_dataset": Param(default=BIGQUERY_RAW_DATASET, type="string"),
        "taxonomy_source_table": Param(default="metabase_collection", type="string"),
        "taxonomy_destination_dataset": Param(
            default=BIGQUERY_RAW_DATASET, type="string"
        ),
        "taxonomy_destination_table": Param(
            default="metabase_collection_taxonomy", type="string"
        ),
    },
    tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
) as dag:
    kpo_common = dict(
        orchestration_mode="celery",
        queue="k8s-watcher",
        runtime_mode="gitsynced",
        runtime_branch="{{ params.branch }}",
        runtime_image="py313",
        runtime_image_tag="v1",
        microservice_path=MICROSERVICE_PATH,
        env_vars={"PROJECT_NAME": GCP_PROJECT_ID},
        service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-admin",
        container_resources=DEFAULT_CONTAINER_RESOURCES,
    )

    archive_metabase_cards_op = CustomKubernetesPodOperator(
        task_id="archive_metabase_cards_op",
        arguments=["main.py", "archive"],
        **kpo_common,
    )

    sync_permissions_op = CustomKubernetesPodOperator(
        task_id="sync_permissions_op",
        arguments=["main.py", "permissions"],
        **kpo_common,
    )

    compute_metabase_dependencies_op = CustomKubernetesPodOperator(
        task_id="compute_metabase_dependencies_op",
        arguments=["main.py", "dependencies"],
        **kpo_common,
    )

    compute_metabase_taxonomy_op = CustomKubernetesPodOperator(
        task_id="compute_metabase_taxonomy_op",
        arguments=[
            "main.py",
            "taxonomy",
            "--dataset-name",
            "{{ params.taxonomy_source_dataset }}",
            "--table-name",
            "{{ params.taxonomy_source_table }}",
            "--destination-dataset",
            "{{ params.taxonomy_destination_dataset }}",
            "--destination-table",
            "{{ params.taxonomy_destination_table }}",
        ],
        **kpo_common,
    )

    (
        archive_metabase_cards_op
        >> sync_permissions_op
        >> compute_metabase_dependencies_op
        >> compute_metabase_taxonomy_op
    )
