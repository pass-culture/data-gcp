from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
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
# Split tables; eval_* (users and candidate items at the cutoff, one tower's features
# each) are only used with params.cutoff_evaluation
SPLITS = ["training", "validation", "test", "eval_user", "eval_item"]
EVAL_SPLIT_TOWERS = {"eval_user": "user", "eval_item": "item"}


def split_table_name(split: str) -> str:
    """Name of a split's tables (BigQuery tmp, GCS): train.py and evaluate.py read
    recommendation_{training,validation,test}_data by default."""
    if split in EVAL_SPLIT_TOWERS:
        return f"two_tower_{split}_data"
    return f"recommendation_{split}_data"


DAG_NAME = "algo_training_two_towers"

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
        # G2 + 1 L4 (24 GB GPU memory, 128 GB RAM); L4s only fit on G2 machines
        "prod": "g2-standard-32",
    },
    "gpu_type": {
        "dev": "nvidia-tesla-t4",
        "stg": "nvidia-tesla-t4",
        "prod": "nvidia-l4",
    },
}

default_args = {
    "start_date": datetime(2022, 11, 30),
    "on_failure_callback": on_failure_vm_callback,
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}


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
                default=gce_params["gpu_type"][ENV_SHORT_NAME],
                enum=INSTANCES_TYPES["gpu"]["name"],
            ),
            "gpu_count": Param(default=1, enum=INSTANCES_TYPES["gpu"]["count"]),
            "instance_name": Param(
                default=gce_params["instance_name"]
                + "-"
                + train_params["config_file_name"],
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
            "evaluate_on_dummy": Param(
                default=False,
                type="boolean",
                description="Whether to evaluate the model on dummy data",
            ),
            "export_weights": Param(
                default=True,
                type="boolean",
                description="Log every weight, the vocabularies, the input layout and "
                "model_manifest.json to MLflow (weights/), for the two-tower diagnostic",
            ),
            "item_vectors": Param(
                default=False,
                type="boolean",
                description="Export the item vector table (two_tower_item_vector) and pass it "
                "to train.py: needed by configs with vector_lookup features (at-date configs)",
            ),
            "cutoff_evaluation": Param(
                default=False,
                type="boolean",
                description="Evaluate at a cutoff T (dbt two_tower_eval_cutoff_date, run "
                "date - 30 days): train before T, test on the clicks from T on, ranked "
                "among the items bookable at T, with features at T; metrics also for "
                "cold users and items. Needs an at-date config (e.g. at-date-features) "
                "and input_type click_v2",
            ),
            "export_towers": Param(
                default=True,
                type="boolean",
                description="Log each tower as a standalone SavedModel to MLflow "
                "(user_tower/, item_tower/), for the two-tower diagnostic",
            ),
        },
    ) as dag
):
    start = EmptyOperator(task_id="start", dag=dag)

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
    # params.cutoff_evaluation switches the split SQL files to an evaluation at a cutoff
    with TaskGroup(group_id="split_train_val_test") as split_train_val_test:
        split_tasks = {}
        for dataset in SPLITS:
            # The params.input_type tells the .sql files which table to take as input
            split_tasks[dataset] = BigQueryInsertJobOperator(
                project_id=GCP_PROJECT_ID,
                task_id=f"create_{dataset}_table",
                configuration={
                    "query": {
                        "query": (
                            IMPORT_TRAINING_SQL_PATH / f"two_tower_{dataset}_data.sql"
                        ).as_posix(),
                        "useLegacySql": False,
                        "destinationTable": {
                            "projectId": GCP_PROJECT_ID,
                            "datasetId": BIGQUERY_TMP_DATASET,
                            "tableId": f"{DATE}_{split_table_name(dataset)}",
                        },
                        "writeDisposition": "WRITE_TRUNCATE",
                    }
                },
                dag=dag,
            )

        split_tasks["training"] >> split_tasks["validation"] >> split_tasks["test"]

        # Item vectors (vector_lookup features), placeholder when params.item_vectors is off
        split_tasks["item_vectors"] = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="create_item_vectors_table",
            configuration={
                "query": {
                    "query": (
                        IMPORT_TRAINING_SQL_PATH / "two_tower_item_vectors.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_two_tower_item_vectors",
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
            dag=dag,
        )

    with TaskGroup(group_id="import_tables_to_bucket") as import_tables:
        import_tasks = {}
        for split in SPLITS:
            import_tasks[split] = BigQueryInsertJobOperator(
                project_id=GCP_PROJECT_ID,
                task_id=f"store_{split}_data",
                configuration={
                    "extract": {
                        "sourceTable": {
                            "projectId": GCP_PROJECT_ID,
                            "datasetId": BIGQUERY_TMP_DATASET,
                            "tableId": f"{DATE}_{split_table_name(split)}",
                        },
                        "compression": None,
                        "destinationUris": f"{dag_config['STORAGE_PATH']}/raw_{split_table_name(split)}/data-*.parquet",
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
                        "tableId": f"{DATE}_two_tower_item_vectors",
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
        for split in SPLITS:
            command = (
                f"PYTHONPATH=. python {dag_config['MODEL_DIR']}/preprocess.py "
                "--config-file-name {{ params.config_file_name }} "
                f"--input-dataframe-file-name raw_{split_table_name(split)} "
                f"--output-dataframe-file-name {split_table_name(split)}"
            )
            if split in EVAL_SPLIT_TOWERS:
                command = (
                    "{% if params.cutoff_evaluation %}"
                    f"{command} --tower {EVAL_SPLIT_TOWERS[split]}"
                    f"{{% else %}}echo 'cutoff_evaluation off: {split} not used'"
                    "{% endif %}"
                )
            preprocess_data_tasks[split] = SSHGCEOperator(
                task_id=f"preprocess_{split}",
                instance_name="{{ params.instance_name }}",
                base_dir=dag_config["BASE_DIR"],
                environment=dag_config,
                command=command,
                dag=dag,
            )
        (
            preprocess_data_tasks["training"]
            >> preprocess_data_tasks["validation"]
            >> preprocess_data_tasks["test"]
            >> preprocess_data_tasks["eval_user"]
            >> preprocess_data_tasks["eval_item"]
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
        "{{ '--export-weights' if params.export_weights else '--no-export-weights' }} "
        "{{ '--export-towers' if params.export_towers else '--no-export-towers' }} "
        "{{ '--eval-user-table-name two_tower_eval_user_data "
        "--eval-item-table-name two_tower_eval_item_data' "
        "if params.cutoff_evaluation else '' }} "
        "{{ '--item-vector-table-name item_vectors' if params.item_vectors else '' }}",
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
        "--dummy {{ params.evaluate_on_dummy }} "
        "{{ '--cutoff-eval' if params.cutoff_evaluation else '' }}",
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
        f"--dataset-id {BIGQUERY_ML_PREPROCESSING_DATASET}",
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
    (start >> split_train_val_test >> import_tables >> preprocess_data)
