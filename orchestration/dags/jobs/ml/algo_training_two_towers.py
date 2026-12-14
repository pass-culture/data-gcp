import re
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)
from airflow.utils.task_group import TaskGroup
from common import macros
from common.alerts import SLACK_ALERT_CHANNEL_WEBHOOK_TOKEN
from common.alerts.ml_training import create_algo_training_slack_block
from common.callback import on_failure_vm_callback
from common.config import (
    BIGQUERY_ML_PREPROCESSING_DATASET,
    BIGQUERY_ML_RECOMMENDATION_DATASET,
    BIGQUERY_TMP_DATASET,
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCE_BASE_PREFIX,
    GCE_ZONES,
    GCP_PROJECT_ID,
    INSTANCES_TYPES,
    ML_BUCKET_TEMP,
    MLFLOW_URL,
)
from common.operators.gce import (
    DeleteGCEOperator,
    InstallDependenciesOperator,
    SSHGCEOperator,
    StartGCEOperator,
)
from common.operators.slack import SendSlackMessageOperator
from common.utils import get_airflow_schedule

from jobs.crons import SCHEDULE_DICT
from jobs.ml.constants import IMPORT_TRAINING_SQL_PATH

DATE = "{{ ts_nodash }}"
DAG_NAME = "algo_training_two_towers"
# dag_id and MLflow experiment of the production runs, which test copies
# (orchestration/scripts/create_test_dag.py renames DAG_NAME) must never write to.
# Named so that the test copy script does not rename it (it renames the first
# "DAG_NAME =" / "DAG_ID =" it finds).
PRODUCTION_RUN_DAG = "algo_training_two_towers"
PRODUCTION_EXPERIMENT_NAME = f"{PRODUCTION_RUN_DAG}_v1.2_{ENV_SHORT_NAME}"

# Environment variables to export before running commands
dag_config = {
    "STORAGE_PATH": f"gs://{ML_BUCKET_TEMP}/algo_training_{ENV_SHORT_NAME}/{DAG_NAME}_{DATE}",
    "BASE_DIR": "data-gcp/jobs/ml_jobs/algo_training",
    "MODEL_DIR": "two_towers_model",
    "TRAIN_DIR": "/home/airflow/train",
}

# Params
train_params = {
    "config_file_name": {
        "prod": "default-features",
        "dev": "default-features",
        "stg": "default-features",
    }[ENV_SHORT_NAME],
    "run_name": "updated-loss-202502",
    "batch_size": {"prod": 2048, "dev": 8192, "stg": 4096}[ENV_SHORT_NAME],
    "embedding_size": 64,
    "train_set_size": 0.95 if ENV_SHORT_NAME == "prod" else 0.8,
    "event_day_number": {"prod": 90, "dev": 365, "stg": 30}[ENV_SHORT_NAME],
    "experiment_name": f"{DAG_NAME}_v1.2_{ENV_SHORT_NAME}",
}
gce_params = {
    "instance_name": f"algo-training-two-towers-{ENV_SHORT_NAME}",
    "instance_type": {
        "dev": "n1-standard-2",
        "stg": "n1-highmem-8",
        "prod": "n1-highmem-32",
    },
}
# VM of the scheduled run
DEFAULT_INSTANCE_NAME = (
    gce_params["instance_name"] + "-" + train_params["config_file_name"]
)

default_args = {
    "start_date": datetime(2022, 11, 30),
    "on_failure_callback": on_failure_vm_callback,
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}


def run_isolation_problems(params: dict, env: str, dag_id: str) -> list[str]:
    """Why a prod experiment, i.e. a run of a branch other than production or a run of a
    test copy of this DAG (any branch), would write where the production runs do: the
    MLflow experiment read by the retrieval API build and the endpoint monitoring, the
    embedding tables uploaded to BigQuery, or the VM of the scheduled run. Empty when
    the run is isolated, or is a production run.

    Inputs are only read, and the temporary tables (BigQuery tmp dataset, GCS
    STORAGE_PATH) are already named after the run's timestamp.
    """
    is_production_run = (
        dag_id == PRODUCTION_RUN_DAG and params["branch"] == "production"
    )
    if env != "prod" or is_production_run:
        return []
    problems = []
    if params["experiment_name"] == PRODUCTION_EXPERIMENT_NAME:
        problems.append(
            f"experiment_name is the production experiment "
            f"{PRODUCTION_EXPERIMENT_NAME}: use another one"
        )
    if params["upload_embeddings"] and not params["embeddings_table_suffix"]:
        problems.append(
            "upload_embeddings writes to the production embedding tables: set "
            "embeddings_table_suffix (e.g. _sandbox) or upload_embeddings to false"
        )
    if params["instance_name"] == DEFAULT_INSTANCE_NAME:
        problems.append(
            f"instance_name is the scheduled run's VM {DEFAULT_INSTANCE_NAME}: "
            "use another one"
        )
    return problems


# GCE instance names: 1 to 63 characters, lowercase letters, digits and dashes,
# starting with a letter and not ending with a dash
GCE_INSTANCE_NAME_MAX_LENGTH = 63
GCE_INSTANCE_NAME_RE = re.compile(r"[a-z]([-a-z0-9]*[a-z0-9])?")


def instance_name_problems(instance_name: str, prefix: str = GCE_BASE_PREFIX) -> list:
    """Why the VM name the GCE operators build, "<prefix>-<instance_name>", would be
    rejected by GCE. Empty when valid.

    >>> instance_name_problems("two-towers-kcore", prefix="airflow-prod")
    []
    >>> instance_name_problems("Two_Towers", prefix="airflow-prod")
    ['VM name airflow-prod-Two_Towers: only lowercase letters, digits and dashes, starting with a letter and not ending with a dash']
    >>> instance_name_problems("x" * 60, prefix="airflow-prod")[0][-48:]
    'is 73 characters long, GCE allows 63: shorten it'
    """
    name = f"{prefix}-{instance_name}"
    problems = []
    if len(name) > GCE_INSTANCE_NAME_MAX_LENGTH:
        problems.append(
            f"VM name {name} (instance_name prefixed by {prefix}-) is {len(name)} "
            f"characters long, GCE allows {GCE_INSTANCE_NAME_MAX_LENGTH}: shorten it"
        )
    if not GCE_INSTANCE_NAME_RE.fullmatch(name):
        problems.append(
            f"VM name {name}: only lowercase letters, digits and dashes, starting "
            "with a letter and not ending with a dash"
        )
    return problems


def check_run_params(**kwargs):
    """Fails the run before anything is written or started: invalid VM name (any
    run), or prod experiment (other branch than production, or test copy of this DAG)
    that is not isolated."""
    params = kwargs["params"]
    dag_id = kwargs["dag"].dag_id
    problems = instance_name_problems(params["instance_name"]) + (
        run_isolation_problems(params, ENV_SHORT_NAME, dag_id)
    )
    if problems:
        raise AirflowFailException(
            f"Invalid run parameters (dag {dag_id}, branch {params['branch']}): "
            + "; ".join(problems)
        )


def should_upload_embeddings(**kwargs):
    upload_embeddings = kwargs["params"].get("upload_embeddings", True)
    return "upload_embeddings" if upload_embeddings else "skip_upload_embeddings"


with (
    DAG(
        DAG_NAME,
        default_args=default_args,
        description="Custom training job",
        schedule=get_airflow_schedule(SCHEDULE_DICT[DAG_NAME][ENV_SHORT_NAME]),
        catchup=False,
        dagrun_timeout=timedelta(minutes=1440),
        user_defined_macros=macros.default,
        template_searchpath=DAG_FOLDER,
        render_template_as_native_obj=True,  # be careful using this because "3.10" is rendered as 3.1 if not double escaped
        doc_md="This DAG is used to train a two-towers model. It takes the data from ml_reco__training_data_click which is computed every day.",
        tags=[DAG_TAGS.DS.value, DAG_TAGS.VM.value],
        params={
            "branch": Param(
                default="production" if ENV_SHORT_NAME == "prod" else "master",
                type="string",
            ),
            "config_file_name": Param(
                default=train_params["config_file_name"],
                type="string",
            ),
            "batch_size": Param(
                default=str(train_params["batch_size"]),
                type="string",
            ),
            "embedding_size": Param(
                default=str(train_params["embedding_size"]),
                type="string",
            ),
            "train_set_size": Param(
                default=str(train_params["train_set_size"]),
                type="string",
            ),
            "event_day_number": Param(
                default=str(train_params["event_day_number"]),
                type="string",
            ),
            # TODO: Voir si on peut le supprimer, sinon mettre un enum
            "input_type": Param(
                default="click",
                type="string",
            ),
            "instance_type": Param(
                default=gce_params["instance_type"][ENV_SHORT_NAME],
                type="string",
            ),
            "gpu_type": Param(
                default="nvidia-tesla-t4", enum=INSTANCES_TYPES["gpu"]["name"]
            ),
            "gpu_count": Param(default=1, enum=INSTANCES_TYPES["gpu"]["count"]),
            "instance_name": Param(
                default=DEFAULT_INSTANCE_NAME,
                type="string",
            ),
            "gce_zone": Param(default="europe-west1-b", enum=GCE_ZONES),
            "provisioning_model": Param(
                default="STANDARD" if ENV_SHORT_NAME == "dev" else "FLEX_START",
                enum=["STANDARD", "FLEX_START"],
                description="""VM provisioning model. STANDARD requests capacity
                            immediately (fails on stockout). FLEX_START uses Dynamic
                            Workload Scheduler (DWS) to queue the GPU request until
                            capacity is available (queue held for up to
                            request_valid_for_duration, max 2h).""",
            ),
            "max_run_duration": Param(
                default="30h",
                type="string",
                description="""(FLEX_START only) Max VM run duration before it is
                            auto-deleted. Accepts e.g. '12h', '1d2h', or seconds.
                            Max 7 days.""",
            ),
            "request_valid_for_duration": Param(
                default="2h",
                type="string",
                description="""(FLEX_START only) How long DWS holds the request in
                            queue while the VM is PENDING. Accepts e.g. '2h', '90m'.
                            Must be 0 or between 90s and 2h.""",
            ),
            "reservation_name": Param(
                default=None,
                type=["string", "null"],
                description="""Name of a specific Compute Engine reservation to
                            consume. When set, requires provisioning_model=STANDARD
                            and instance_type/gpu_type/gpu_count/gce_zone must match
                            the reservation exactly. Leave empty to not target one.""",
            ),
            "run_name": Param(
                default=train_params["run_name"], type=["string", "null"]
            ),
            "experiment_name": Param(
                default=train_params["experiment_name"], type=["string", "null"]
            ),
            "upload_embeddings": Param(
                default=True,
                type="boolean",
                description="Whether to upload embeddings to BigQuery after training",
            ),
            "export_towers": Param(
                default=False,
                type="boolean",
                description="Also export each tower (SavedModel), the model weights "
                "and the lookup vocabularies, to the run's MLflow artifacts (export/) "
                "and GCS folder (export/).",
            ),
            "embeddings_table_suffix": Param(
                default="",
                type="string",
                pattern="^[a-z0-9_]*$",
                description="Suffix of the embedding tables, e.g. _sandbox: "
                "two_tower_{user,item}_embedding_history<suffix>. Empty: production "
                "tables. Required to upload embeddings from a test run in prod. The "
                "embeddings are also written as parquet to the run's GCS folder "
                "(embeddings/{user,item}/).",
            ),
            "evaluate_on_dummy": Param(
                default=False,
                type="boolean",
                description="Whether to evaluate the model on dummy data",
            ),
        },
    ) as dag
):
    start = EmptyOperator(task_id="start", dag=dag)

    # Fails before anything is written or started: invalid VM name, or prod
    # experiment (other branch than production, or test copy) using the production
    # experiment, embedding tables or VM
    check_params = PythonOperator(
        task_id="check_run_params",
        python_callable=check_run_params,
        dag=dag,
    )

    gce_instance_start = StartGCEOperator(
        task_id="gce_start_task",
        preemptible=False,
        instance_name="{{ params.instance_name }}",
        instance_type="{{ params.instance_type }}",
        gce_zone="{{ params.gce_zone }}",
        gpu_count="{{ params.gpu_count }}",
        gpu_type="{{ params.gpu_type }}",
        labels={"job_type": "long_ml", "dag_name": DAG_NAME},
        provisioning_model="{{ params.provisioning_model }}",
        max_run_duration="{{ params.max_run_duration }}",
        request_valid_for_duration="{{ params.request_valid_for_duration }}",
        reservation_name="{{ params.reservation_name }}",
        execution_timeout=timedelta(hours=3),
        retries=3,
    )

    fetch_install_code = InstallDependenciesOperator(
        task_id="fetch_install_code",
        instance_name="{{ params.instance_name }}",
        branch="{{ params.branch }}",
        python_version="'3.11'",
        base_dir=dag_config["BASE_DIR"],
        retries=2,
    )

    # TODO: Refacto this part to do that in Python (or at least the train/val/test split)
    with TaskGroup(group_id="split_train_val_test") as split_train_val_test:
        split_tasks = {}
        for dataset in ["training", "validation", "test"]:
            # The params.input_type tells the .sql files which table to take as input
            split_tasks[dataset] = BigQueryInsertJobOperator(
                project_id=GCP_PROJECT_ID,
                task_id=f"create_{dataset}_table",
                configuration={
                    "query": {
                        "query": (
                            IMPORT_TRAINING_SQL_PATH
                            / f"recommendation_{dataset}_data.sql"
                        ).as_posix(),
                        "useLegacySql": False,
                        "destinationTable": {
                            "projectId": GCP_PROJECT_ID,
                            "datasetId": BIGQUERY_TMP_DATASET,
                            "tableId": f"{DATE}_recommendation_{dataset}_data",
                        },
                        "writeDisposition": "WRITE_TRUNCATE",
                    }
                },
                dag=dag,
            )

        split_tasks["training"] >> split_tasks["validation"] >> split_tasks["test"]

        # Item metadata vectors of the vector_lookup feature, one row per item
        split_tasks["item_vectors"] = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="create_item_vectors_table",
            configuration={
                "query": {
                    "query": (
                        IMPORT_TRAINING_SQL_PATH / "recommendation_item_vectors.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_recommendation_item_vectors",
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
            dag=dag,
        )

    with TaskGroup(group_id="import_tables_to_bucket") as import_tables:
        import_tasks = {}
        for split in ["training", "validation", "test"]:
            import_tasks[split] = BigQueryInsertJobOperator(
                project_id=GCP_PROJECT_ID,
                task_id=f"store_{split}_data",
                configuration={
                    "extract": {
                        "sourceTable": {
                            "projectId": GCP_PROJECT_ID,
                            "datasetId": BIGQUERY_TMP_DATASET,
                            "tableId": f"{DATE}_recommendation_{split}_data",
                        },
                        "compression": None,
                        "destinationUris": f"{dag_config['STORAGE_PATH']}/raw_recommendation_{split}_data/data-*.parquet",
                        "destinationFormat": "PARQUET",
                    }
                },
                dag=dag,
            )

        import_tasks["item_vectors"] = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="store_item_vectors",
            configuration={
                "extract": {
                    "sourceTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_recommendation_item_vectors",
                    },
                    "compression": None,
                    "destinationUris": f"{dag_config['STORAGE_PATH']}/item_vectors/data-*.parquet",
                    "destinationFormat": "PARQUET",
                }
            },
            dag=dag,
        )

        import_tasks["booking"] = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="import_booking_to_bucket",
            configuration={
                "extract": {
                    "sourceTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_ML_RECOMMENDATION_DATASET,
                        "tableId": "training_data_booking",
                    },
                    "compression": None,
                    "destinationUris": f"{dag_config['STORAGE_PATH']}/bookings/data-*.parquet",
                    "destinationFormat": "PARQUET",
                }
            },
            dag=dag,
        )

    with TaskGroup(group_id="preprocess_data") as preprocess_data:
        preprocess_data_tasks = {}
        for split in ["training", "validation", "test"]:
            preprocess_data_tasks[split] = SSHGCEOperator(
                task_id=f"preprocess_{split}",
                instance_name="{{ params.instance_name }}",
                base_dir=dag_config["BASE_DIR"],
                environment=dag_config,
                command=f"PYTHONPATH=. python {dag_config['MODEL_DIR']}/preprocess.py "
                "--config-file-name {{ params.config_file_name }} "
                f"--input-dataframe-file-name raw_recommendation_{split}_data "
                f"--output-dataframe-file-name recommendation_{split}_data",
                dag=dag,
            )
        (
            preprocess_data_tasks["training"]
            >> preprocess_data_tasks["validation"]
            >> preprocess_data_tasks["test"]
        )

    train = SSHGCEOperator(
        task_id="train",
        instance_name="{{ params.instance_name }}",
        base_dir=dag_config["BASE_DIR"],
        environment=dag_config,
        command=f"PYTHONPATH=. python {dag_config['MODEL_DIR']}/train.py "
        "--config-file-name {{ params.config_file_name }} "
        "--experiment-name {{ params.experiment_name }} "
        "--batch-size {{ params.batch_size }} "
        "--embedding-size {{ params.embedding_size }} "
        "--seed {{ ds_nodash }} "
        "--run-name {{ params.run_name }} "
        "--item-vector-table-name item_vectors "
        "{{ '--export-towers' if params.export_towers else '--no-export-towers' }}",
        dag=dag,
        deferrable=True,
    )

    evaluate = SSHGCEOperator(
        task_id="evaluate",
        instance_name="{{ params.instance_name }}",
        base_dir=dag_config["BASE_DIR"],
        environment=dag_config,
        command=f"PYTHONPATH=. python {dag_config['MODEL_DIR']}/evaluate.py "
        "--experiment-name {{ params.experiment_name }} "
        "--dummy {{ params.evaluate_on_dummy }} ",
        dag=dag,
    )

    branch_upload_embeddings = BranchPythonOperator(
        task_id="branch_upload_embeddings",
        python_callable=should_upload_embeddings,
        dag=dag,
    )

    skip_upload_embeddings = EmptyOperator(
        task_id="skip_upload_embeddings",
        dag=dag,
    )

    upload_embeddings = SSHGCEOperator(
        task_id="upload_embeddings",
        instance_name="{{ params.instance_name }}",
        base_dir=dag_config["BASE_DIR"],
        environment=dag_config,
        command=f"PYTHONPATH=. python {dag_config['MODEL_DIR']}/upload_embeddings_to_bq.py "
        "--experiment-name {{ params.experiment_name }} "
        "--run-name {{ params.run_name }} "
        f"--dataset-id {BIGQUERY_ML_PREPROCESSING_DATASET} "
        "--table-suffix '{{ params.embeddings_table_suffix }}' "
        f"--gcs-output-path {dag_config['STORAGE_PATH']}/embeddings",
        dag=dag,
    )

    gce_instance_stop = DeleteGCEOperator(
        task_id="gce_stop_task",
        instance_name="{{ params.instance_name }}",
        trigger_rule="none_failed",
    )

    send_slack_notif_success = SendSlackMessageOperator(
        task_id="send_slack_notif_success",
        webhook_token=SLACK_ALERT_CHANNEL_WEBHOOK_TOKEN,
        trigger_rule="none_failed",
        block=create_algo_training_slack_block(
            dag_config["MODEL_DIR"], MLFLOW_URL, ENV_SHORT_NAME
        ),
    )

    (
        start
        >> check_params
        >> gce_instance_start
        >> fetch_install_code
        >> preprocess_data
        >> train
        >> evaluate
        >> branch_upload_embeddings
        >> [upload_embeddings, skip_upload_embeddings]
        >> gce_instance_stop
        >> send_slack_notif_success
    )
    (check_params >> split_train_val_test >> import_tables >> preprocess_data)
