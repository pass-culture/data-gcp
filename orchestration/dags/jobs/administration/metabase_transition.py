import datetime

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator
from common import macros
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

DAG_NAME = "metabase_transition"
MICROSERVICE_PATH = "jobs/etl_jobs/external/metabase"

default_dag_args = {
    "start_date": datetime.datetime(2020, 12, 21),
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
    "project_id": GCP_PROJECT_ID,
}

with DAG(
    DAG_NAME,
    default_args=default_dag_args,
    description="Migrate Metabase cards after BigQuery table/column renames",
    schedule_interval=None,
    catchup=False,
    dagrun_timeout=datetime.timedelta(minutes=120),
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME in ("prod", "prd") else "master",
            type="string",
        ),
        "database_name": Param(
            default="Pass Culture BigQuery",
            type="string",
        ),
        "card_ids": Param(
            default=None,
            type=["null", "string"],
            description="Comma-separated card IDs to migrate (optional, empty = all cards)",
        ),
        "dry_run": Param(
            default=False,
            type="boolean",
        ),
    },
    tags=[DAG_TAGS.DE.value, DAG_TAGS.POD.value],
) as dag:
    start = EmptyOperator(task_id="start", dag=dag)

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
        container_resources=DEFAULT_CONTAINER_RESOURCES,
    )

    # Arguments are joined into a `sh -c` string: quote values containing spaces.
    switch_metabase_cards_op = CustomKubernetesPodOperator(
        task_id="switch_metabase_cards_op",
        arguments=[
            "main.py",
            "migrate",
            "--database-name",
            "'{{ params.database_name }}'",
            "{% if params.card_ids %}--card-ids '{{ params.card_ids }}'{% endif %}",
            "{% if params.dry_run %}--dry-run{% endif %}",
        ],
        **kpo_common,
    )

    skip_verify_on_dry_run = ShortCircuitOperator(
        task_id="skip_verify_on_dry_run",
        python_callable=lambda params: not params["dry_run"],
    )

    # After a real migration: no card left on a legacy table, every card on the new table runs.
    verify_metabase_cards_op = CustomKubernetesPodOperator(
        task_id="verify_metabase_cards_op",
        arguments=[
            "main.py",
            "verify",
            "--database-name",
            "'{{ params.database_name }}'",
            "{% if params.card_ids %}--card-ids '{{ params.card_ids }}'{% endif %}",
        ],
        **kpo_common,
    )

    (
        start
        >> switch_metabase_cards_op
        >> skip_verify_on_dry_run
        >> verify_metabase_cards_op
    )
