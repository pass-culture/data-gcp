"""Manual staging-only MAB feature publication and reward candidates."""

from datetime import date, datetime, timedelta, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from common.config import (
    DAG_TAGS,
    DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)
from common.dbt.dbt_executors import run_dbt_command
from common.operators.kubernetes import CustomKubernetesPodOperator
from common.utils import delayed_waiting_operator, get_airflow_schedule
from kubernetes.client import V1ResourceRequirements

from jobs.crons import SCHEDULE_DICT

DAG_ID = "mab_candidate_pipeline"
MICROSERVICE_PATH = "jobs/etl_jobs/internal/sync_recommendation"


def check_staging(enable_candidate_sync):
    if ENV_SHORT_NAME != "stg" or GCP_PROJECT_ID != "passculture-data-ehp":
        raise AirflowException(
            "The MAB candidate pipeline is restricted to EHP staging"
        )
    if enable_candidate_sync is not True:
        raise AirflowException(
            "Explicit enable_candidate_sync confirmation is required"
        )


def build_models(models, ds, **context):
    check_staging(True)
    if date.fromisoformat(ds) != datetime.now(timezone.utc).date():
        raise AirflowException("Candidate features do not support historical backfills")
    run_dbt_command(
        ["build", "--select", *models],
        dbt_vars={
            "execution_date": ds,
            "mab_user_interaction_enabled": True,
            "mab_candidate_models_enabled": True,
            "mab_attribution_validated": False,
            "mab_historical_metadata_validated": False,
        },
        params={"target": "stg"},
        ds=ds,
    )


with DAG(
    DAG_ID,
    start_date=datetime(2026, 1, 1),
    schedule=get_airflow_schedule(SCHEDULE_DICT[DAG_ID].get(ENV_SHORT_NAME)),
    catchup=False,
    render_template_as_native_obj=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=8),
    tags=[DAG_TAGS.DE.value, DAG_TAGS.DBT.value],
    params={
        "enable_candidate_sync": Param(default=False, type="boolean"),
        "branch": Param(default="master", type="string", pattern=r"^[A-Za-z0-9._/-]+$"),
        "warn_embedding_age_days": Param(default=90, type="integer", minimum=0),
    },
) as dag:
    guard = PythonOperator(
        task_id="confirm_staging",
        python_callable=check_staging,
        op_kwargs={"enable_candidate_sync": "{{ params.enable_candidate_sync }}"},
    )
    wait_for_dbt = delayed_waiting_operator(
        dag=dag, external_dag_id="dbt_run_dag", window_days=2
    )
    features = PythonOperator(
        task_id="build_features",
        python_callable=build_models,
        op_kwargs={
            "models": [
                "int_pcreco__mab_user_interaction",
                "int_pcreco__mab_semantic_history_candidates",
                "int_pcreco__mab_semantic_history",
                "ml_feat__mab_user_features",
            ]
        },
    )
    reward = PythonOperator(
        task_id="build_reward_candidates",
        python_callable=build_models,
        op_kwargs={"models": ["int_pcreco__mab_decision", "mrt_reco__mab_reward"]},
    )
    sync = CustomKubernetesPodOperator(
        task_id="publish_features",
        orchestration_mode="celery",
        queue="k8s-watcher",
        runtime_mode="gitsynced",
        runtime_branch="{{ params.branch }}",
        runtime_image="py312",
        runtime_image_tag="v1",
        microservice_path=MICROSERVICE_PATH,
        service_account_name=f"sa-airflow-dags-rcs-{ENV_SHORT_NAME}-etl",
        arguments=[
            "mab_feature_sync.py",
            "--bucket-path",
            f"gs://{DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME}/export/mab_user_features",
            "--date",
            "{{ ds }}",
            "--warn-embedding-age-days",
            "{{ params.warn_embedding_age_days }}",
        ],
        container_resources=V1ResourceRequirements(
            requests={"cpu": "1", "memory": "3Gi"},
            limits={"cpu": "2", "memory": "8Gi"},
        ),
    )
    end = EmptyOperator(
        task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    guard >> wait_for_dbt >> [features, reward]
    features >> sync
    [sync, reward] >> end
