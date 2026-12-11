"""Test DAG: deferrable VM jobs that publish their state and logs to the vm_jobs/ prefix
of the Airflow remote logs bucket, followed by the triggerer through GCS.

Several jobs run in parallel on the same VM, to show that each task-instance attempt
gets its own folder, laid out like Airflow task logs:

    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=run_vm_job/attempt=1/
    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=run_vm_job/attempt=2/      (fail=true)
    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=run_vm_job_short/attempt=1/
    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=job_group.grouped_job/attempt=1/
    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=mapped_job/map_index=0/attempt=1/
    vm_jobs/dag_id=test_vm_logging/run_id=<run>/task_id=mapped_job/map_index=1/attempt=1/

Each folder holds status, heartbeat, output_tail and, at the end, output.log. The tasks
defer, then resume when their status turns final.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from common.callback import on_failure_vm_callback
from common.config import DAG_FOLDER, DAG_TAGS, ENV_SHORT_NAME, VM_JOBS_BASE_URI
from common.operators.gce import (
    DeleteGCEOperator,
    InstallDependenciesOperator,
    SSHGCEOperator,
    StartGCEOperator,
)

DAG_NAME = "test_vm_logging"
BASE_DIR = "data-gcp/jobs/etl_jobs/internal/vm_logging_test"
INSTANCE_NAME = "{{ params.instance_name }}"

default_args = {
    "start_date": datetime(2026, 12, 1),
    "on_failure_callback": on_failure_vm_callback,
    "retries": 0,
}

# Shared by every VM job of the DAG
vm_job_args = {
    "instance_name": INSTANCE_NAME,
    "base_dir": BASE_DIR,
    "deferrable": True,
    "deferrable_monitor": "gcs",
    "poll_interval": 60,
}

with DAG(
    DAG_NAME,
    default_args=default_args,
    description="Test VM job logging to vm_jobs/ and its pick-up by the triggerer",
    schedule=None,
    catchup=False,
    dagrun_timeout=timedelta(minutes=90),
    template_searchpath=DAG_FOLDER,
    tags=[DAG_TAGS.DE.value, DAG_TAGS.VM.value],
    doc_md=__doc__,
    params={
        # Branch that holds jobs/etl_jobs/internal/vm_logging_test (cloned by the VM)
        "branch": Param(default="test-logs", type="string"),
        "instance_name": Param(
            default=f"test-vm-logging-{ENV_SHORT_NAME}", type="string"
        ),
        "instance_type": Param(default="n1-standard-2", type="string"),
        "wait_minutes": Param(default=15, type="number"),
        "fail": Param(
            default=False,
            type="boolean",
            description="Make run_vm_job exit 1 at the end; with its retry, it then "
            "leaves attempt=1/ and attempt=2/ folders",
        ),
    },
) as dag:
    start = EmptyOperator(task_id="start")

    gce_instance_start = StartGCEOperator(
        task_id="gce_start_task",
        preemptible=False,
        instance_name=INSTANCE_NAME,
        instance_type="{{ params.instance_type }}",
        labels={"dag_name": DAG_NAME},
    )

    install_dependencies = InstallDependenciesOperator(
        task_id="install_dependencies",
        instance_name=INSTANCE_NAME,
        branch="{{ params.branch }}",
        base_dir=BASE_DIR,
        python_version="3.12",
    )

    # Main job: 15 min by default; retried once to show attempt=1/ and attempt=2/
    run_vm_job = SSHGCEOperator(
        task_id="run_vm_job",
        command="python main.py --wait-minutes {{ params.wait_minutes }}"
        "{{ ' --fail' if params.fail else '' }}",
        retries=1,
        retry_delay=timedelta(seconds=30),
        **vm_job_args,
    )

    # Another task of the same run, on the same VM at the same time
    run_vm_job_short = SSHGCEOperator(
        task_id="run_vm_job_short",
        command="python main.py --wait-minutes 2",
        **vm_job_args,
    )

    # Task in a task group: task_id "job_group.grouped_job"
    with TaskGroup(group_id="job_group") as job_group:
        SSHGCEOperator(
            task_id="grouped_job",
            command="python main.py --wait-minutes 3",
            **vm_job_args,
        )

    # Mapped task: one folder per map_index
    mapped_job = SSHGCEOperator.partial(task_id="mapped_job", **vm_job_args).expand(
        command=[
            "python main.py --wait-minutes 1",
            "python main.py --wait-minutes 4",
        ]
    )

    gce_instance_delete = DeleteGCEOperator(
        task_id="gce_stop_task",
        instance_name=INSTANCE_NAME,
        trigger_rule="all_done",
    )

    vm_jobs = [run_vm_job, run_vm_job_short, job_group, mapped_job]
    start >> gce_instance_start >> install_dependencies >> vm_jobs
    vm_jobs >> gce_instance_delete

if VM_JOBS_BASE_URI:
    dag.doc_md += f"\nVM jobs base URI in this environment: `{VM_JOBS_BASE_URI}`\n"
