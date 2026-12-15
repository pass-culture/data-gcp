"""Manual DAG (dev / stg only) to test the "gcs" monitor of deferrable SSH GCE jobs.

One VM, raw shell commands (no repo clone, no venv), each task deferred to the
triggerer which follows the job through VM_JOBS_BASE_URI:
- short_step: a 30s job.
- long_step: a job longer than several poll intervals (heartbeat / output_tail).
- parallel_step_a / parallel_step_b: two jobs on the same VM at the same time.
- flaky_step: fails its first `failing_attempts` tries, then succeeds (one status
  folder per attempt: .../attempt=1, attempt=2, ...).
- mapped_step: dynamic task mapping (one status folder per map_index).
- ssh_monitor_step: same job with the "ssh" monitor, for comparison.
"""

import datetime

from airflow import DAG
from airflow.models import Param
from common.config import DAG_TAGS, ENV_SHORT_NAME
from common.operators.gce import (
    BaseSSHGCEOperator,
    DeleteGCEOperator,
    StartGCEOperator,
)

DAG_NAME = "test_deferrable_gcs_monitor"
GCE_INSTANCE = f"test-deferrable-gcs-{ENV_SHORT_NAME}"
POLL_INTERVAL = 60

# Each command is one brace group so that the job wrapper's "> output" redirect and
# ERR trap apply to the whole command (a failing `test` marks the job failed).
SHORT_COMMAND = '{ echo "short step, try {{ ti.try_number }}"; sleep 30; echo done; }'
LONG_COMMAND = (
    "{ for i in $(seq 1 {{ params.long_job_minutes }}); do "
    'echo "minute $i / {{ params.long_job_minutes }}"; sleep 60; done; }'
)
PARALLEL_COMMAND = '{ echo "parallel step {{ ti.task_id }}"; sleep 120; echo done; }'
FLAKY_COMMAND = (
    '{ echo "flaky step, try {{ ti.try_number }}"; sleep 20; '
    "test {{ ti.try_number }} -gt {{ params.failing_attempts }}; }"
)
MAPPED_COMMANDS = [
    f'{{ echo "mapped job {i}"; sleep {30 * (i + 1)}; echo done; }}' for i in range(3)
]

default_dag_args = {
    "start_date": datetime.datetime(2026, 12, 1),
    "retries": 0,
}

if ENV_SHORT_NAME != "prod":
    with DAG(
        DAG_NAME,
        default_args=default_dag_args,
        description="Test deferrable SSH GCE jobs followed through GCS (gcs monitor)",
        doc_md=__doc__,
        schedule=None,
        catchup=False,
        dagrun_timeout=datetime.timedelta(minutes=60),
        params={
            "long_job_minutes": Param(default=6, type="integer", minimum=1),
            "failing_attempts": Param(default=1, type="integer", minimum=0, maximum=2),
        },
        tags=[DAG_TAGS.DE.value, DAG_TAGS.VM.value],
    ) as dag:
        gce_instance_start = StartGCEOperator(
            task_id="gce_start_task",
            instance_name=GCE_INSTANCE,
            labels={"job_type": "long_task", "dag_name": DAG_NAME},
        )

        def gcs_step(task_id: str, command: str, **kwargs):
            return BaseSSHGCEOperator(
                task_id=task_id,
                instance_name=GCE_INSTANCE,
                command=command,
                deferrable=True,
                deferrable_monitor="gcs",
                poll_interval=POLL_INTERVAL,
                **kwargs,
            )

        short_step = gcs_step("short_step", SHORT_COMMAND)
        long_step = gcs_step("long_step", LONG_COMMAND)
        parallel_steps = [
            gcs_step(f"parallel_step_{suffix}", PARALLEL_COMMAND)
            for suffix in ("a", "b")
        ]
        flaky_step = gcs_step(
            "flaky_step",
            FLAKY_COMMAND,
            retries=2,
            retry_delay=datetime.timedelta(seconds=30),
        )
        mapped_step = BaseSSHGCEOperator.partial(
            task_id="mapped_step",
            instance_name=GCE_INSTANCE,
            deferrable=True,
            deferrable_monitor="gcs",
            poll_interval=POLL_INTERVAL,
        ).expand(command=MAPPED_COMMANDS)
        ssh_monitor_step = BaseSSHGCEOperator(
            task_id="ssh_monitor_step",
            instance_name=GCE_INSTANCE,
            command=SHORT_COMMAND,
            deferrable=True,
            deferrable_monitor="ssh",
            poll_interval=POLL_INTERVAL,
        )

        gce_instance_delete = DeleteGCEOperator(
            task_id="gce_delete_task",
            instance_name=GCE_INSTANCE,
            trigger_rule="all_done",
        )

        gce_instance_start >> short_step >> parallel_steps >> long_step
        long_step >> [flaky_step, mapped_step, ssh_monitor_step] >> gce_instance_delete
