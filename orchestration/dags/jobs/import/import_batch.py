from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from common import macros
from common.alerts.task_fail import task_fail_slack_alert
from common.config import (
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.operators.bigquery import bigquery_job_task
from common.operators.kubernetes import (
    DEFAULT_CONTAINER_RESOURCES,
    CustomKubernetesPodOperator,
)
from common.utils import get_airflow_schedule
from dependencies.batch.import_batch import import_batch_tables

MICROSERVICE_PATH = "jobs/etl_jobs/external/batch"
DAG_NAME = "import_batch"

default_args = {
    "start_date": datetime(2022, 4, 13),
    "on_failure_callback": task_fail_slack_alert,
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    DAG_NAME,
    default_args=default_args,
    description="Import batch push notifications statistics",
    schedule=get_airflow_schedule("0 0 * * *"),  # import every day at 00:00
    catchup=False,
    dagrun_timeout=timedelta(minutes=300),
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME in ("prod", "prd") else "master",
            type="string",
        ),
        # Stats are re-read over this window. Batch serves at most 6 months:
        # run once with 180 to load the available history.
        "lookback_days": Param(default=30, type="integer", minimum=1, maximum=180),
    },
    template_searchpath=DAG_FOLDER,
    user_defined_macros=macros.default,
    tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
) as dag:
    start = EmptyOperator(task_id="start")

    _kpo_common = {
        "orchestration_mode": "celery",
        "queue": "k8s-watcher",
        "runtime_mode": "gitsynced",
        "runtime_branch": "{{ params.branch }}",
        "runtime_image": "py313",
        "runtime_image_tag": "v1",
        "microservice_path": MICROSERVICE_PATH,
        "service_account_name": f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-etl",
        "container_resources": DEFAULT_CONTAINER_RESOURCES,
        "retries": 2,
    }

    import_ios = CustomKubernetesPodOperator(
        task_id="import_ios",
        arguments=["main.py", GCP_PROJECT_ID, ENV_SHORT_NAME, "ios"],
        **_kpo_common,
    )

    import_android = CustomKubernetesPodOperator(
        task_id="import_android",
        arguments=["main.py", GCP_PROJECT_ID, ENV_SHORT_NAME, "android"],
        **_kpo_common,
    )

    import_orchestrations = CustomKubernetesPodOperator(
        task_id="import_orchestrations",
        arguments=[
            "import_orchestrations.py",
            GCP_PROJECT_ID,
            ENV_SHORT_NAME,
            "--lookback-days",
            "{{ params.lookback_days }}",
        ],
        **_kpo_common,
    )

    analytics_tasks = {
        table: bigquery_job_task(dag=dag, table=table, job_params=job_params)
        for table, job_params in import_batch_tables.items()
    }

    end = EmptyOperator(task_id="end")

    # Transactional and campaigns come from two Batch APIs: one can fail without
    # blocking the other.
    (
        start
        >> [import_ios, import_android]
        >> analytics_tasks["batch_transactions"]
        >> end
    )
    start >> import_orchestrations >> analytics_tasks["batch_campaigns"] >> end
