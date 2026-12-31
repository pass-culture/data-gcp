import os
from datetime import datetime, timedelta
from typing import NamedTuple

from airflow import DAG
from airflow.models import Param
from airflow.models.baseoperator import chain
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.utils.task_group import TaskGroup
from common import macros
from common.config import (
    BIGQUERY_ML_LINKAGE_DATASET,
    BIGQUERY_SANDBOX_DATASET,
    BIGQUERY_TMP_DATASET,
    DAG_FOLDER,
    DAG_TAGS,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
    ML_BUCKET_TEMP,
)
from common.operators.gce import (
    DeleteGCEOperator,
    InstallDependenciesOperator,
    SSHGCEOperator,
    StartGCEOperator,
)
from common.utils import get_airflow_schedule

from jobs.crons import SCHEDULE_DICT
from jobs.ml.constants import IMPORT_LINKAGE_SQL_PATH

DATE = "{{ ts_nodash }}"
DAG_ID = "link_items"
# -------------------------------------------------------------------------
# DAG CONFIG
# -------------------------------------------------------------------------

DAG_CONFIG = {
    "ID": DAG_ID,
    "ENVIROMENT": {
        "GCP_PROJECT": GCP_PROJECT_ID,
        "ENV_SHORT_NAME": ENV_SHORT_NAME,
    },
    "BASE_PATHS": {
        "GCS_FOLDER": f"linkage_item_{ENV_SHORT_NAME}/linkage_{DATE}",
        "STORAGE": f"gs://{ML_BUCKET_TEMP}/linkage_item_{ENV_SHORT_NAME}/linkage_{DATE}",
    },
    "DIRS": {
        "BASE": "data-gcp/jobs/ml_jobs/item_linkage/",
        "INPUT_SOURCES": "sources_data",
        "INPUT_CANDIDATES": "candidates_data",
        # Read by every workflow's select step: same names as in
        # jobs/ml_jobs/item_linkage/src/workflows/paths.py.
        "SOURCES_CLEAN": "sources_clean",
        "CANDIDATES_CLEAN": "candidates_clean",
        # <run>/<workflow>/links: the output contract of a workflow, written by its
        # assign_ids step (src/workflows/paths.py, src/common/contract.py).
        "LINKS": "links",
        # Run-level folders: same names as in src/workflows/paths.py.
        "EXPORT_STATS": "export_stats",
    },
    "BIGQUERY": {
        "INPUT_SOURCES_TABLE": f"{DATE}_input_sources_table",
        "INPUT_CANDIDATES_TABLE": f"{DATE}_input_candidates_data",
        # Written to tmp_<env> as {ts_nodash}_preserved_links. The SQL builds the
        # same name from params.preserved_links_table.
        "PRESERVED_LINKS_TABLE": "preserved_links",
        # tmp_<env>.{ts_nodash}_export_stats: offers the report step cannot see
        # (linkage_export_stats.sql).
        "EXPORT_STATS_TABLE": "export_stats",
        # sandbox_<env>.linked_<workflow>, one per entry of LINKAGE_WORKFLOWS.
        "LINKED_TABLE_PREFIX": "linked_",
        "ITEM_MAPPING_TABLE": "item_offer_mapping",
    },
    "PARAMS": {
        "BATCH_SIZE": 100000,
        # link_method values a run may preserve. offer_clustering is deliberately
        # absent: the offer workflow only compares candidates with each other, so
        # preserved clusters could not take in new copies of the same work.
        "PRESERVABLE_LINK_METHODS": ["product_linkage"],
    },
}


class LinkageWorkflow(NamedTuple):
    name: str
    # Rank in build_mapping.sql: the lowest wins when an offer is linked twice.
    # 0 is the preserved links.
    priority: int
    steps: list[str]


# Run in this order: a workflow's candidates may include the offers a previous one
# did not match (candidates.from_unmatched_of). name and steps must match
# jobs/ml_jobs/item_linkage/configs/workflows/<name>.yaml: checked by the job's
# tests and by .agents/skills/item-linkage-plan/scripts/check_constraints.py.
LINKAGE_WORKFLOWS = [
    LinkageWorkflow(
        name="product",
        priority=1,
        steps=["select", "retrieve", "match", "assign_ids", "evaluate"],
    ),
    LinkageWorkflow(
        name="offer_cluster",
        priority=2,
        steps=["select", "retrieve", "match", "cluster", "assign_ids", "evaluate"],
    ),
]
# Steps that read parquet in batches.
BATCHED_STEPS = {"select", "retrieve"}
# Steps that can run for hours on a full run: deferrable VM tasks.
DEFERRABLE_STEPS = {"retrieve", "match"}
# The run date, as build_mapping.sql sets linked_at: a scheduled run's
# logical_date is the start of its interval, a manual run's is its trigger time.
RUN_DATE = '{{ ([logical_date, data_interval_end] | max).strftime("%Y-%m-%d") }}'

GCE_PARAMS = {
    "instance_name": f"linkage-item-{ENV_SHORT_NAME}",
    "instance_type": {
        "dev": "n1-standard-2",
        "stg": "n1-standard-8",
        "prod": "n1-standard-32",
    },
}

DEFAULT_ARGS = {
    "start_date": datetime(2022, 11, 30),
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


# -------------------------------------------------------------------------
# HELPER FUNCTIONS
# -------------------------------------------------------------------------
def build_path(base_path, sub_path):
    """Helper to build GCS/OS paths."""
    return os.path.join(base_path, sub_path)


def step_command(step: str, workflow: str) -> str:
    """Command of one workflow step on the VM: main.py <step> --workflow <name>."""
    command = (
        f"uv run python main.py {step} --workflow {workflow} "
        f"--run-path {DAG_CONFIG['BASE_PATHS']['STORAGE']} "
    )
    if step in BATCHED_STEPS:
        command += f"--batch-size {DAG_CONFIG['PARAMS']['BATCH_SIZE']} "
    if step == "assign_ids":
        # Used by id_from target workflows (product) only; ignored by the others.
        command += (
            "{{ '--recompute-product-ties' if params.recompute_product_ties else '' }}"
        )
    return command


def create_ssh_task(task_id, command, instance_name, base_dir, deferrable=False):
    """Helper to create an SSHGCEOperator with minimal boilerplate.

    deferrable=True is for long-running steps: the job runs in the background on
    the VM and a trigger polls it, instead of holding a synchronous SSH session
    (and a worker slot) for hours.
    """
    return SSHGCEOperator(
        task_id=task_id,
        instance_name=instance_name,
        base_dir=base_dir,
        environment=DAG_CONFIG["ENVIROMENT"],
        command=command,
        deferrable=deferrable,
        poll_interval=300,
    )


# -------------------------------------------------------------------------
# DAG DEFINITION
# -------------------------------------------------------------------------
with DAG(
    DAG_CONFIG["ID"],
    default_args=DEFAULT_ARGS,
    description="Process to link items using semantic vectors (grouped by product/offer).",
    schedule=get_airflow_schedule(SCHEDULE_DICT[DAG_CONFIG["ID"]][ENV_SHORT_NAME]),
    catchup=False,
    dagrun_timeout=timedelta(minutes=1440),
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    tags=[DAG_TAGS.DS.value, DAG_TAGS.VM.value],
    # Each run reads the mapping written by the previous run, and the sandbox
    # tables linked_<workflow> are shared: never run two at once.
    max_active_runs=1,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME == "prod" else "master",
            type="string",
        ),
        "instance_type": Param(
            default=GCE_PARAMS["instance_type"][ENV_SHORT_NAME],
            type="string",
        ),
        "instance_name": Param(
            default=GCE_PARAMS["instance_name"],
            type="string",
        ),
        "batch_size": Param(
            default=DAG_CONFIG["PARAMS"]["BATCH_SIZE"],
            type="integer",
        ),
        # link_method values NOT recomputed by this run: their offers keep their
        # link and stay out of the candidates pool. Every other method is relinked.
        # Only PRESERVABLE_LINK_METHODS are accepted (validated at trigger time).
        # Default: product links are kept; pass [] to recompute them as well.
        "preserved_link_methods": Param(
            default=DAG_CONFIG["PARAMS"]["PRESERVABLE_LINK_METHODS"],
            type="array",
            items={
                "type": "string",
                "enum": DAG_CONFIG["PARAMS"]["PRESERVABLE_LINK_METHODS"],
            },
            uniqueItems=True,
        ),
        # When true, preserved links flagged has_product_tie (the offer matched
        # several products with the same score) are recomputed as well, and
        # assign_ids resolves every tie without preferring the previous
        # item_id. Use it after a change to the tie-break rule
        # (resolve_product_ties) instead of preserved_link_methods=[].
        "recompute_product_ties": Param(default=False, type="boolean"),
        # When false, the run report is not computed: import_export_stats returns
        # an empty table and the report task only logs that it is disabled. Use it
        # when the report is meaningless or failing, e.g. a first run with an empty
        # item_offer_mapping (every offer would look new).
        "run_report": Param(default=True, type="boolean"),
    },
) as dag:
    # ---------------------------------------------------------------------
    # START / END
    # ---------------------------------------------------------------------
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # ---------------------------------------------------------------------
    # 0) PREPARE TABLES READ BACK BY THE LINKAGE QUERIES
    # ---------------------------------------------------------------------
    prepare_linkage_tables = BigQueryInsertJobOperator(
        project_id=GCP_PROJECT_ID,
        task_id="prepare_linkage_tables",
        configuration={
            "query": {
                "query": (
                    IMPORT_LINKAGE_SQL_PATH / "prepare_linkage_tables.sql"
                ).as_posix(),
                "useLegacySql": False,
            }
        },
        params={"ml_linkage_dataset": BIGQUERY_ML_LINKAGE_DATASET},
    )

    # ---------------------------------------------------------------------
    # 1) IMPORT DATA
    # ---------------------------------------------------------------------
    with TaskGroup(
        "import_data", tooltip="Import data from SQL to BQ"
    ) as import_data_group:
        import_preserved_links = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="import_preserved_links",
            configuration={
                "query": {
                    "query": (
                        IMPORT_LINKAGE_SQL_PATH / "linkage_preserved_links.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_"
                        + DAG_CONFIG["BIGQUERY"]["PRESERVED_LINKS_TABLE"],
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
            params={"ml_linkage_dataset": BIGQUERY_ML_LINKAGE_DATASET},
        )

        import_sources = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="import_sources",
            configuration={
                "query": {
                    "query": (
                        IMPORT_LINKAGE_SQL_PATH / "linkage_item_sources_data.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": DAG_CONFIG["BIGQUERY"]["INPUT_SOURCES_TABLE"],
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
        )

        import_candidates = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="import_candidates",
            configuration={
                "query": {
                    "query": (
                        IMPORT_LINKAGE_SQL_PATH / "linkage_item_candidates_data.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": DAG_CONFIG["BIGQUERY"]["INPUT_CANDIDATES_TABLE"],
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
            params={
                "ml_linkage_dataset": BIGQUERY_ML_LINKAGE_DATASET,
                "preserved_links_table": DAG_CONFIG["BIGQUERY"][
                    "PRESERVED_LINKS_TABLE"
                ],
            },
        )

        # Read by the report step: the offers that left the pipeline and the new
        # offers that did not enter it, which are not candidates.
        import_export_stats = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="import_export_stats",
            configuration={
                "query": {
                    "query": (
                        IMPORT_LINKAGE_SQL_PATH / "linkage_export_stats.sql"
                    ).as_posix(),
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_"
                        + DAG_CONFIG["BIGQUERY"]["EXPORT_STATS_TABLE"],
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
            params={
                "ml_linkage_dataset": BIGQUERY_ML_LINKAGE_DATASET,
                "preserved_links_table": DAG_CONFIG["BIGQUERY"][
                    "PRESERVED_LINKS_TABLE"
                ],
                # Without the {ts_nodash}_ prefix, which the SQL adds.
                "input_candidates_table": DAG_CONFIG["BIGQUERY"][
                    "INPUT_CANDIDATES_TABLE"
                ].removeprefix(f"{DATE}_"),
            },
        )

        # Candidates leave out the offers whose link this run preserves.
        import_preserved_links >> import_candidates >> import_export_stats

    # ---------------------------------------------------------------------
    # 2) EXPORT DATA (FROM BQ TO GCS)
    # ---------------------------------------------------------------------
    with TaskGroup(
        "export_data", tooltip="Export data from BQ to GCS"
    ) as export_data_group:
        export_sources_bq = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="export_sources_bq",
            configuration={
                "extract": {
                    "sourceTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": DAG_CONFIG["BIGQUERY"]["INPUT_SOURCES_TABLE"],
                    },
                    "compression": None,
                    "destinationFormat": "PARQUET",
                    "destinationUris": os.path.join(
                        DAG_CONFIG["BASE_PATHS"]["STORAGE"],
                        DAG_CONFIG["DIRS"]["INPUT_SOURCES"],
                        "data-*.parquet",
                    ),
                }
            },
        )

        export_candidates_bq = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="export_candidates_bq",
            configuration={
                "extract": {
                    "sourceTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": DAG_CONFIG["BIGQUERY"]["INPUT_CANDIDATES_TABLE"],
                    },
                    "compression": None,
                    "destinationFormat": "PARQUET",
                    "destinationUris": os.path.join(
                        DAG_CONFIG["BASE_PATHS"]["STORAGE"],
                        DAG_CONFIG["DIRS"]["INPUT_CANDIDATES"],
                        "data-*.parquet",
                    ),
                }
            },
        )

        export_export_stats_bq = BigQueryInsertJobOperator(
            project_id=GCP_PROJECT_ID,
            task_id="export_export_stats_bq",
            configuration={
                "extract": {
                    "sourceTable": {
                        "projectId": GCP_PROJECT_ID,
                        "datasetId": BIGQUERY_TMP_DATASET,
                        "tableId": f"{DATE}_"
                        + DAG_CONFIG["BIGQUERY"]["EXPORT_STATS_TABLE"],
                    },
                    "destinationFormat": "NEWLINE_DELIMITED_JSON",
                    # .ndjson, not .json: BigQueryInsertJobOperator renders a
                    # templated string ending in .json or .sql as a template file.
                    "destinationUris": os.path.join(
                        DAG_CONFIG["BASE_PATHS"]["STORAGE"],
                        DAG_CONFIG["DIRS"]["EXPORT_STATS"],
                        "data-*.ndjson",
                    ),
                }
            },
        )

    # ---------------------------------------------------------------------
    # 3) GCE INSTANCE START + CODE FETCH + INSTALL DEPS
    # ---------------------------------------------------------------------
    gce_instance_start = StartGCEOperator(
        task_id="gce_start_task",
        preemptible=False,
        instance_name="{{ params.instance_name }}",
        instance_type="{{ params.instance_type }}",
        retries=2,
        labels={"job_type": "long_ml", "dag_name": DAG_CONFIG["ID"]},
    )

    fetch_install_code = InstallDependenciesOperator(
        task_id="fetch_install_code",
        instance_name="{{ params.instance_name }}",
        branch="{{ params.branch }}",
        python_version="3.11",
        base_dir=DAG_CONFIG["DIRS"]["BASE"],
        retries=2,
    )

    # MLflow run of this DAG run, named after the run date (the same date as
    # linked_at in build_mapping.sql). Its id is kept in the run folder on GCS, so
    # retries and clears of this DAG run log to it and other DAG runs never do.
    start_mlflow_run = create_ssh_task(
        task_id="start_mlflow_run",
        command="uv run python main.py start_run "
        f"--run-path {DAG_CONFIG['BASE_PATHS']['STORAGE']} "
        f"--run-name 'run_{RUN_DATE}' "
        "--dag-run-id '{{ run_id }}' "
        "--params '{{ params | tojson }}' ",
        instance_name="{{ params.instance_name }}",
        base_dir=DAG_CONFIG["DIRS"]["BASE"],
    )

    # ---------------------------------------------------------------------
    # 4) PREPROCESS DATA (sources / candidates)
    # ---------------------------------------------------------------------
    with TaskGroup(
        "process_data", tooltip="Preprocess data tasks"
    ) as process_data_group:
        process_sources = create_ssh_task(
            task_id="process_sources",
            deferrable=True,
            command="uv run python main.py preprocess "
            f"--input-path {build_path(DAG_CONFIG['BASE_PATHS']['STORAGE'], DAG_CONFIG['DIRS']['INPUT_SOURCES'])}/data-*.parquet "
            f"--output-path {build_path(DAG_CONFIG['BASE_PATHS']['STORAGE'], DAG_CONFIG['DIRS']['SOURCES_CLEAN'])} "
            f"--batch-size {DAG_CONFIG['PARAMS']['BATCH_SIZE']} ",
            instance_name="{{ params.instance_name }}",
            base_dir=DAG_CONFIG["DIRS"]["BASE"],
        )

        process_candidates = create_ssh_task(
            task_id="process_candidates",
            deferrable=True,
            command="uv run python main.py preprocess "
            f"--input-path {build_path(DAG_CONFIG['BASE_PATHS']['STORAGE'], DAG_CONFIG['DIRS']['INPUT_CANDIDATES'])}/data-*.parquet "
            f"--output-path {build_path(DAG_CONFIG['BASE_PATHS']['STORAGE'], DAG_CONFIG['DIRS']['CANDIDATES_CLEAN'])} "
            f"--batch-size {DAG_CONFIG['PARAMS']['BATCH_SIZE']} ",
            instance_name="{{ params.instance_name }}",
            base_dir=DAG_CONFIG["DIRS"]["BASE"],
        )

    # ---------------------------------------------------------------------
    # 5) LINKAGE WORKFLOWS: one task group per entry of LINKAGE_WORKFLOWS
    # ---------------------------------------------------------------------
    workflow_groups = []
    for workflow in LINKAGE_WORKFLOWS:
        with TaskGroup(
            workflow.name, tooltip=f"{workflow.name} linkage workflow"
        ) as workflow_group:
            tasks = []
            for step in workflow.steps:
                tasks.append(
                    create_ssh_task(
                        task_id=step,
                        command=step_command(step, workflow.name),
                        instance_name="{{ params.instance_name }}",
                        base_dir=DAG_CONFIG["DIRS"]["BASE"],
                        deferrable=step in DEFERRABLE_STEPS,
                    )
                )
                if step == "assign_ids":
                    # The output contract goes to BigQuery before evaluate runs.
                    tasks.append(
                        GCSToBigQueryOperator(
                            project_id=GCP_PROJECT_ID,
                            task_id="load_links_into_bq",
                            bucket=ML_BUCKET_TEMP,
                            source_objects=build_path(
                                DAG_CONFIG["BASE_PATHS"]["GCS_FOLDER"],
                                f"{workflow.name}/{DAG_CONFIG['DIRS']['LINKS']}/data.parquet",
                            ),
                            destination_project_dataset_table=(
                                f"{BIGQUERY_SANDBOX_DATASET}."
                                f"{DAG_CONFIG['BIGQUERY']['LINKED_TABLE_PREFIX']}{workflow.name}"
                            ),
                            source_format="PARQUET",
                            write_disposition="WRITE_TRUNCATE",
                            autodetect=True,
                        )
                    )
            chain(*tasks)
        workflow_groups.append(workflow_group)

    # ---------------------------------------------------------------------
    # 6) REPORT: the run's input (previous mapping) against its output (links),
    # logged to the MLflow run, next to export_item_mapping
    # (jobs/ml_jobs/item_linkage/docs/design/observability.md)
    # ---------------------------------------------------------------------
    report = create_ssh_task(
        task_id="report",
        command="{% if params.run_report %}"
        "uv run python main.py report "
        f"--run-path {DAG_CONFIG['BASE_PATHS']['STORAGE']} "
        + "".join(f"--workflow {workflow.name} " for workflow in LINKAGE_WORKFLOWS)
        + f"--run-date {RUN_DATE} "
        + "{% else %}echo 'report disabled by params.run_report'{% endif %}",
        instance_name="{{ params.instance_name }}",
        base_dir=DAG_CONFIG["DIRS"]["BASE"],
    )

    # - ---------------------------------------------------------------------
    #  7) Export item mapping to BigQuery
    # ---------------------------------------------------------------------
    export_item_mapping = BigQueryInsertJobOperator(
        task_id="export_item_mapping",
        configuration={
            "query": {
                "query": (IMPORT_LINKAGE_SQL_PATH / "build_mapping.sql").as_posix(),
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": BIGQUERY_ML_LINKAGE_DATASET,
                    "tableId": DAG_CONFIG["BIGQUERY"]["ITEM_MAPPING_TABLE"],
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
        params={
            "ml_linkage_dataset": BIGQUERY_ML_LINKAGE_DATASET,
            "preserved_links_table": DAG_CONFIG["BIGQUERY"]["PRESERVED_LINKS_TABLE"],
            "linked_table_prefix": DAG_CONFIG["BIGQUERY"]["LINKED_TABLE_PREFIX"],
            "linkage_workflows": [
                {"name": workflow.name, "priority": workflow.priority}
                for workflow in LINKAGE_WORKFLOWS
            ],
        },
    )

    gce_instance_stop = DeleteGCEOperator(
        task_id="gce_stop_task", instance_name="{{ params.instance_name }}"
    )

    # ---------------------------------------------------------------------
    # DAG SEQUENCE
    # ---------------------------------------------------------------------
    (
        start
        >> prepare_linkage_tables
        >> import_data_group
        >> export_data_group
        >> gce_instance_start
    )
    (
        gce_instance_start
        >> fetch_install_code
        # >> install_dependencies
        >> start_mlflow_run
        >> process_data_group
    )

    # Workflows run one after the other, in LINKAGE_WORKFLOWS order: a workflow may
    # read the unmatched offers of the previous one (candidates.from_unmatched_of).
    chain(process_data_group, *workflow_groups, export_item_mapping)

    # The report runs next to export_item_mapping, not before it: it only reads
    # GCS, and a failing report must not block the mapping. The VM stops once
    # both are done; a failed report keeps it up for a retry, like any VM step.
    workflow_groups[-1] >> report >> gce_instance_stop

    # then stop GCE and end
    export_item_mapping >> gce_instance_stop >> end
