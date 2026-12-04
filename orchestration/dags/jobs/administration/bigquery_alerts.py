import datetime

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from common import macros
from common.alerts.freshness import bigquery_freshness_alert
from common.alerts.task_fail import task_fail_slack_alert
from common.config import (
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.operators.kubernetes import (
    DEFAULT_CONTAINER_RESOURCES,
    CustomKubernetesPodOperator,
)
from common.utils import delayed_waiting_operator, get_airflow_schedule

MICROSERVICE_PATH = "jobs/etl_jobs/internal/bigquery_alerts"
DAG_NAME = "bigquery_alerts"

default_dag_args = {
    "start_date": datetime.datetime(2020, 12, 21),
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
    "project_id": GCP_PROJECT_ID,
    "on_failure_callback": task_fail_slack_alert,
}

with DAG(
    DAG_NAME,
    default_args=default_dag_args,
    description="Send alerts when bigquery table is not updated in expected schedule",
    schedule=get_airflow_schedule(
        "00 08 * * *" if ENV_SHORT_NAME in ("prod", "prd") else None
    ),
    catchup=False,
    dagrun_timeout=datetime.timedelta(minutes=120),
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME in ("prod", "prd") else "master",
            type="string",
        ),
        "dry_run": Param(
            default=True,
            type="boolean",
            description="Only report the stale tables that would be moved to sandbox",
        ),
    },
    tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
) as dag:
    start = EmptyOperator(task_id="start", dag=dag)

    wait_transfo = delayed_waiting_operator(dag=dag, external_dag_id="dbt_run_dag")

    get_warning_tables = CustomKubernetesPodOperator(
        task_id="get_warning_tables",
        orchestration_mode="celery",
        queue="k8s-watcher",
        runtime_mode="gitsynced",
        runtime_branch="{{ params.branch }}",
        runtime_image="py310",
        runtime_image_tag="v1",
        microservice_path=MICROSERVICE_PATH,
        service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-admin",
        arguments=[
            "main.py",
            "{{ '--dry-run' if params.dry_run else '--no-dry-run' }}",
        ],
        container_resources=DEFAULT_CONTAINER_RESOURCES,
        do_xcom_push=True,
    )

    warning_alert_slack = PythonOperator(
        task_id="warning_alert_slack",
        python_callable=bigquery_freshness_alert,
        op_kwargs={
            "warning_table_list": "{{ task_instance.xcom_pull(task_ids='get_warning_tables') }}",
        },
        dag=dag,
    )

    start >> wait_transfo >> get_warning_tables >> warning_alert_slack
