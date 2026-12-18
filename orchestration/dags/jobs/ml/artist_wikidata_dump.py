import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.utils.task_group import TaskGroup
from common import macros
from common.callback import on_failure_vm_callback
from common.config import (
    DAG_FOLDER,
    DAG_TAGS,
    DE_DATALAKE_BUCKET_NAME,
    ENV_SHORT_NAME,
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

logger = logging.getLogger(__name__)

DEFAULT_REGION = "europe-west1"
GCE_INSTANCE = f"artist-wikidata-dump-{ENV_SHORT_NAME}"
BASE_DIR = "data-gcp/jobs/ml_jobs/artist"
DAG_NAME = "artist_wikidata_dump"

# Schedule (see SCHEDULE_DICT in jobs/crons.py) runs once a month. Queries are
# optimized and SPARQL failures are now rare enough that a nightly-retry-until-
# success schedule isn't worth the Airflow UI clutter and upkeep it costs; a
# genuine failure retries at the task level (`retries: 5` below) and, beyond
# that, can be re-run by clearing the failed `extract_<target>` tasks of the
# same DAG run, which keeps writing to that run's folder.

# GCS Paths / Filenames
# Two stages:
# 1. Work area (ML temp bucket): one folder per DAG run holding the raw per-target
#    dumps and the merged extraction.
# 2. Published extraction (DE datalake bucket): a single file, overwritten by each
#    successful run, that consumers (artist_linkage, artist_similarity_playlist)
#    read directly.
#
# The run folder is named after the day the run is for (resolved at runtime via
# Jinja, not at DAG parse time): a scheduled run's `logical_date` is the
# *previous* month (start of its data interval), so it uses `data_interval_end`;
# a manual run's data interval is the last completed one (it ends on the 1st), so
# it uses `logical_date`, its trigger time. `max` picks the right one in both
# cases, and both stay fixed when tasks are cleared or retried.
STORAGE_PATH_PREFIX_TEMPLATE = (
    "dump_wikidata/{{ ([logical_date, data_interval_end] | max).strftime('%Y%m%d') }}"
)
STORAGE_PATH_TEMPLATE = f"gs://{ML_BUCKET_TEMP}/{STORAGE_PATH_PREFIX_TEMPLATE}"
WIKIDATA_EXTRACTION_GCS_FILENAME = "wikidata_extraction.parquet"
PUBLISHED_WIKIDATA_EXTRACTION_GCS_OBJECT = (
    f"dump_wikidata_latest/{WIKIDATA_EXTRACTION_GCS_FILENAME}"
)

# One `extract` task per target, each writing its own raw file below, so a SPARQL
# failure on one target is isolated (its own task_id, its own retries) instead of
# forcing every other, already-fetched target to be re-fetched too.
# Must mirror the keys of QUERY_CONFIGS in
# jobs/ml_jobs/artist/src/extraction/wikidata_config.py.
EXTRACTION_TARGETS = ["music", "music_ids", "book", "movie", "gkg"]
RAW_DUMPS_PATH_TEMPLATE = f"{STORAGE_PATH_TEMPLATE}/raw"

# The Wikidata SPARQL endpoint is a shared public endpoint. An Airflow-level
# retry here means something disrupted it badly enough to survive the job's own
# tenacity retries *within* a single attempt (src/extraction/sparql.py) — so
# give it real time to recover instead of coming back at Airflow's 5-minute
# default.
EXTRACT_RETRY_DELAY = timedelta(minutes=10)
EXTRACT_MAX_RETRY_DELAY = timedelta(minutes=30)

default_args = {
    "start_date": datetime(2024, 12, 1),
    "on_failure_callback": on_failure_vm_callback,
    "retries": 5,
}


with DAG(
    DAG_NAME,
    default_args=default_args,
    description="Artist extraction from wikidata",
    schedule=get_airflow_schedule(SCHEDULE_DICT[DAG_NAME]),
    catchup=False,
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    tags=[DAG_TAGS.DS.value, DAG_TAGS.VM.value],
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME == "prod" else "master",
            type="string",
        ),
        "instance_type": Param(
            default="n1-standard-2" if ENV_SHORT_NAME == "dev" else "n1-standard-8",
            type="string",
        ),
    },
) as dag:
    with TaskGroup("dag_init") as dag_init:
        logging_task = PythonOperator(
            task_id="logging_task",
            python_callable=lambda: logger.info(
                "Task executed for branch : %s and instance : %s on env : %s",
                dag.params.get("branch"),
                dag.params.get("instance_type"),
                ENV_SHORT_NAME,
            ),
            dag=dag,
        )

    with TaskGroup("vm_init") as vm_init:
        gce_instance_start = StartGCEOperator(
            task_id="gce_start_task",
            instance_name=GCE_INSTANCE,
            instance_type="{{ params.instance_type }}",
            preemptible=False,
            labels={"dag_name": DAG_NAME},
        )

        fetch_install_code = InstallDependenciesOperator(
            task_id="fetch_install_code",
            instance_name=GCE_INSTANCE,
            branch="{{ params.branch }}",
            python_version="3.11",
            base_dir=BASE_DIR,
            # Empty group (see pyproject.toml): extract_from_wikidata.py's whole call
            # chain only needs base deps. Passed explicitly for demonstration
            extras=["extraction"],
            retries=2,
        )
        gce_instance_start >> fetch_install_code

    with TaskGroup("extract_from_wikidata") as extract_from_wikidata:
        # Chained sequentially (not parallel) so we don't hammer the shared Wikidata
        # SPARQL endpoint with several heavy queries at once.
        # `trigger_rule="all_done"` after the first target means one target
        # genuinely failing does not stop the others from being attempted in the
        # same run: each raw file is independent, so there's no reason a bad `book`
        # extract should block `movie`/`gkg` from still being fetched.
        previous_extract_task = None
        for target in EXTRACTION_TARGETS:
            extract_task = SSHGCEOperator(
                task_id=f"extract_{target}",
                instance_name=GCE_INSTANCE,
                base_dir=BASE_DIR,
                retry_delay=EXTRACT_RETRY_DELAY,
                retry_exponential_backoff=True,
                max_retry_delay=EXTRACT_MAX_RETRY_DELAY,
                command=f"""
                     uv run python main.py extraction extract \
                    --query-name {target} \
                    --output-file-path {os.path.join(RAW_DUMPS_PATH_TEMPLATE, f"{target}.parquet")}
                    """,
                trigger_rule="all_success"
                if previous_extract_task is None
                else "all_done",
            )
            if previous_extract_task is not None:
                previous_extract_task >> extract_task
            previous_extract_task = extract_task

    merge_wikidata_extraction = SSHGCEOperator(
        task_id="merge_wikidata_extraction",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        # Always attempt merge: it reads each target's raw file straight from this
        # run's GCS folder, so a target that failed on this attempt but succeeded on
        # an earlier attempt of the same run (before a clear) still has a usable raw
        # file. It only hard-fails (see cli/extraction.py::merge) if a required
        # target has no raw file in this run's folder.
        trigger_rule="all_done",
        command=f"""
             uv run python main.py extraction merge \
            --input-dir-path {RAW_DUMPS_PATH_TEMPLATE} \
            --output-file-path {os.path.join(STORAGE_PATH_TEMPLATE, WIKIDATA_EXTRACTION_GCS_FILENAME)}
            """,
    )

    # Only publish once the merge succeeded (default `all_success`), so consumers
    # always read the last complete extraction.
    publish_wikidata_extraction = GCSToGCSOperator(
        task_id="publish_wikidata_extraction",
        source_bucket=ML_BUCKET_TEMP,
        source_object=f"{STORAGE_PATH_PREFIX_TEMPLATE}/{WIKIDATA_EXTRACTION_GCS_FILENAME}",
        destination_bucket=DE_DATALAKE_BUCKET_NAME,
        destination_object=PUBLISHED_WIKIDATA_EXTRACTION_GCS_OBJECT,
        exact_match=True,
    )

    gce_instance_stop = DeleteGCEOperator(
        task_id="gce_stop_task",
        instance_name=GCE_INSTANCE,
        # Always tear down the VM via the graph, whatever the outcome above —
        # don't rely solely on `on_failure_callback` to catch the failure path.
        trigger_rule="all_done",
    )

    (
        dag_init
        >> vm_init
        >> extract_from_wikidata
        >> merge_wikidata_extraction
        >> [publish_wikidata_extraction, gce_instance_stop]
    )
