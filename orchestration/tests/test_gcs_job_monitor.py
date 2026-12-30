"""Deferrable VM jobs monitored through GCS (status published by the VM, read by the
triggerer without SSH)."""

import asyncio
import os
import stat
import subprocess
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import google.auth
import pytest
from common.hooks.gce import DeferrableSSHGCEJobManager, vm_job_status_uri
from common.operators import gce as operators
from common.operators.gce import SSHGCEOperator
from common.triggers import gce as triggers
from common.triggers.gce import DeferrableGCSJobMonitorTrigger

FAKE_GSUTIL = """#!/bin/bash
# gsutil [-q] [-h HEADER] cp SRC gs://bucket/path, written under $FAKE_GCS/bucket/path
while [ "$1" != "cp" ]; do shift; done
shift
src=$1
dst=$2
path="$FAKE_GCS/${dst#gs://}"
mkdir -p "$(dirname "$path")"
if [ "$src" = "-" ]; then cat > "$path"; else cp "$src" "$path"; fi
"""


def test_vm_job_status_uri_follows_airflow_log_layout():
    assert (
        vm_job_status_uri(
            "gs://logs/vm_jobs/",
            dag_id="dag",
            run_id="manual__2026-12-10T08:55:06+00:00",
            task_id="grp.train",
            try_number=1,
        )
        == "gs://logs/vm_jobs/dag_id=dag/run_id=manual__2026-12-10T08:55:06+00:00"
        "/task_id=grp.train/attempt=1"
    )


def test_vm_job_status_uri_mapped_task_and_unsafe_characters():
    assert (
        vm_job_status_uri("gs://logs/vm_jobs", "dag", "my run/*", "t", 2, map_index=3)
        == "gs://logs/vm_jobs/dag_id=dag/run_id=my_run__/task_id=t/map_index=3/attempt=2"
    )


def test_each_attempt_gets_its_own_folder():
    uris = {
        vm_job_status_uri("gs://b/vm_jobs", "d", "r", "t", try_number)
        for try_number in (1, 2)
    }
    mapped = {
        vm_job_status_uri("gs://b/vm_jobs", "d", "r", "t", 1, map_index)
        for map_index in (-1, 0, 1)
    }
    assert len(uris) == 2 and len(mapped) == 3


# ------------------------------------------------------------------ VM side (real bash)


STATUS_URI = "gs://bucket/vm_jobs/dag_id=dag/run_id=manual__run/task_id=train/attempt=1"
JOB_ID = "train_manual__run_try1"


def submit_job(
    tmp_path, command, heartbeat_interval=1, gsutil_script=FAKE_GSUTIL, **manager_kwargs
):
    """Run the GCS deferrable wrapper of `command` in bash, with a fake gsutil writing to
    tmp_path/gcs and HOME in tmp_path; returns (completed process, published folder,
    local job folder)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gsutil = bin_dir / "gsutil"
    gsutil.write_text(gsutil_script)
    gsutil.chmod(gsutil.stat().st_mode | stat.S_IEXEC)
    manager = DeferrableSSHGCEJobManager(
        task_id="train",
        task_instance=MagicMock(),
        hook=MagicMock(),
        environment={},
        run_id="manual__run",
        status_uri=STATUS_URI,
        heartbeat_interval=heartbeat_interval,
        job_id=JOB_ID,
        **{"log_upload_retry_delay": 0, **manager_kwargs},
    )
    env = {
        **os.environ,
        "HOME": str(tmp_path),
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "FAKE_GCS": str(tmp_path / "gcs"),
    }
    out = subprocess.run(
        ["bash", "-c", manager._deferrable_command(command)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    published = tmp_path / "gcs" / STATUS_URI.removeprefix("gs://")
    local = tmp_path / "airflow_jobs" / JOB_ID
    return out, published, local


def run_job(tmp_path, command, **kwargs):
    """submit_job that must succeed; returns (published folder, local job folder)."""
    out, published, local = submit_job(tmp_path, command, **kwargs)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip().endswith(JOB_ID)  # job id returned
    return published, local


def wait_final_status(published, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status_file = published / "status"
        if status_file.exists() and status_file.read_text().strip() != "running":
            return status_file.read_text().strip()
        time.sleep(0.2)
    raise AssertionError("no final status published")


def test_vm_publishes_running_then_completed_with_logs(tmp_path):
    published, local = run_job(tmp_path, "sh -c 'echo hello; sleep 2; echo done'")
    # "running" is published before the job id is returned
    assert (published / "status").read_text().strip() in {"running", "completed"}
    assert wait_final_status(published) == "completed"
    assert "hello" in (published / "output_tail.log").read_text()
    assert "done" in (published / "output.log").read_text()
    assert (published / "heartbeat").exists()
    # local files as with the SSH monitor
    assert (local / "status").read_text().strip() == "completed"
    assert (local / "pid").read_text().strip().isdigit()


def test_vm_publishes_failed_with_the_log_tail_and_full_log(tmp_path):
    published, _ = run_job(tmp_path, "sh -c 'echo boom; exit 3'")
    assert wait_final_status(published) == "failed"
    assert "boom" in (published / "output_tail.log").read_text()
    assert "boom" in (published / "output.log").read_text()


def test_submission_fails_when_the_vm_cannot_write_the_status(tmp_path):
    out, published, local = submit_job(
        tmp_path, "sh -c 'echo never'", gsutil_script="#!/bin/bash\nexit 1\n"
    )
    assert out.returncode == 1
    assert "status_upload_failed" in out.stdout and STATUS_URI in out.stdout
    assert (local / "status").read_text().strip() == "failed"
    assert not (local / "pid").exists()  # the job was never started


def test_later_upload_errors_do_not_fail_the_job(tmp_path):
    # Only "status" uploads succeed: heartbeat, output_tail.log and output.log fail
    only_status = FAKE_GSUTIL.replace(
        'while [ "$1" != "cp" ]; do shift; done\nshift\n',
        'while [ "$1" != "cp" ]; do shift; done\nshift\ncase "$2" in */status) ;; *) exit 1 ;; esac\n',
    )
    published, local = run_job(
        tmp_path, "sh -c 'echo hello'", gsutil_script=only_status
    )
    assert wait_final_status(published) == "completed"
    assert not (published / "output.log").exists()
    assert (local / "status").read_text().strip() == "completed"


def test_full_log_upload_is_retried(tmp_path):
    # The first 2 output.log uploads fail (transient errors), the 3rd succeeds
    flaky_log = FAKE_GSUTIL.replace(
        'while [ "$1" != "cp" ]; do shift; done\nshift\n',
        'while [ "$1" != "cp" ]; do shift; done\nshift\n'
        'case "$2" in */output.log)\n'
        '  n=$(cat "$FAKE_GCS.tries" 2>/dev/null || echo 0); echo $((n + 1)) > "$FAKE_GCS.tries"\n'
        '  [ "$n" -lt 2 ] && exit 1 ;;\n'
        "esac\n",
    )
    published, _ = run_job(tmp_path, "sh -c 'echo big log'", gsutil_script=flaky_log)
    assert wait_final_status(published) == "completed"
    assert "big log" in (published / "output.log").read_text()
    assert (tmp_path / "gcs.tries").read_text().strip() == "3"


def test_ssh_mode_command_is_unchanged_without_status_uri():
    manager = DeferrableSSHGCEJobManager(
        task_id="train",
        task_instance=MagicMock(),
        hook=MagicMock(),
        environment={},
        run_id="r",
    )
    command = manager._deferrable_command("echo hi")
    assert "gsutil" not in command and "heartbeat" not in command
    assert manager.job_id == "train_r"  # rebuilt as such by the SSH trigger


# ------------------------------------------------------------------ triggerer side


class FakeTrigger(DeferrableGCSJobMonitorTrigger):
    """Trigger reading scripted GCS objects and VM status instead of GCP."""

    def __init__(self, statuses, heartbeat_age=0.0, vm_status="RUNNING", **kwargs):
        super().__init__(
            task_id="train",
            instance_name="vm",
            zone="europe-west1-b",
            run_id="run",
            status_uri="gs://bucket/vm_jobs/dag/job",
            poll_interval=0,
            **kwargs,
        )
        self.statuses = list(statuses)
        self.age = heartbeat_age
        self.vm_status = vm_status
        self.vm_checks = 0

    async def read_object(self, name):
        if name == "status":
            return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        if name == "output_tail.log":
            return "last lines"
        return None

    async def heartbeat_age(self):
        return self.age

    async def instance_status(self):
        self.vm_checks += 1
        return self.vm_status


def first_event(trigger):
    async def collect():
        async for event in trigger.run():
            return event.payload

    return asyncio.run(collect())


def test_completed_job_gives_completed_event_with_logs():
    event = first_event(FakeTrigger(["running", "running", "completed"]))
    assert event["status"] == "completed"
    assert event["logs"] == "last lines"
    assert event["instance"] == "vm" and event["run_id"] == "run"
    assert event["status_uri"] == "gs://bucket/vm_jobs/dag/job"


@pytest.mark.parametrize("status", ["failed", "interrupted"])
def test_failed_job_gives_error_event(status):
    event = first_event(FakeTrigger(["running", status]))
    assert event["status"] == "error"
    assert status in event["message"]


def test_missing_status_fails_after_retries():
    event = first_event(FakeTrigger([None], not_found_retries=2))
    assert event["status"] == "error"
    assert "after 3 checks" in event["message"]


def test_stale_heartbeat_and_stopped_vm_gives_error():
    trigger = FakeTrigger(["running"], heartbeat_age=1000, vm_status="TERMINATED")
    event = first_event(trigger)
    assert event["status"] == "error"
    assert "TERMINATED" in event["message"]
    assert trigger.vm_checks == 1


def test_stale_heartbeat_but_running_vm_keeps_waiting():
    trigger = FakeTrigger(["running", "running", "completed"], heartbeat_age=1000)
    assert first_event(trigger)["status"] == "completed"
    assert trigger.vm_checks == 2  # checked, then kept waiting


def test_heartbeat_stale_beyond_limit_gives_error():
    event = first_event(
        FakeTrigger(["running"], heartbeat_age=5000, stale_after=900, stale_limit=3600)
    )
    assert event["status"] == "error"
    assert "No heartbeat" in event["message"]


def test_serialize_round_trip():
    trigger = DeferrableGCSJobMonitorTrigger(
        task_id="t",
        instance_name="vm",
        zone="z",
        run_id="r",
        status_uri="gs://b/vm_jobs/d/j/",
        poll_interval=60,
    )
    path, kwargs = trigger.serialize()
    assert path == "common.triggers.gce.DeferrableGCSJobMonitorTrigger"
    rebuilt = DeferrableGCSJobMonitorTrigger(**kwargs)
    assert rebuilt.serialize() == (path, kwargs)
    assert kwargs["status_uri"] == "gs://b/vm_jobs/d/j"


class FakeStorageClient:
    """storage.Client serving {(bucket, object_name): bytes}; records download kwargs."""

    def __init__(self, objects):
        self.objects = objects
        self.calls = []

    def bucket(self, bucket_name):
        client = self

        class Bucket:
            def blob(self, object_name):
                class Blob:
                    def download_as_bytes(self, **kwargs):
                        client.calls.append(kwargs)
                        key = (bucket_name, object_name)
                        if key not in client.objects:
                            raise triggers.NotFound("No such object")
                        return client.objects[key]

                return Blob()

        return Bucket()


def test_read_object_uses_the_service_account_client(monkeypatch):
    client = FakeStorageClient({("bucket", "vm_jobs/dag/job/status"): b"running\n"})
    monkeypatch.setattr(triggers, "service_account_client", lambda kind: client)
    trigger = FakeTrigger(["running"])
    read = DeferrableGCSJobMonitorTrigger.read_object
    assert asyncio.run(read(trigger, "status")) == "running\n"
    assert asyncio.run(read(trigger, "heartbeat")) is None  # missing object


def test_service_account_client_does_not_use_adc(monkeypatch):
    """Credentials come from the metadata server (the pod's service account), never
    from an ADC lookup that CLOUDSDK_CONFIG can redirect."""
    built = {}
    monkeypatch.setattr(triggers, "_sa_clients", {})
    monkeypatch.setattr(triggers.compute_engine, "Credentials", lambda: "sa-creds")
    monkeypatch.setattr(
        triggers.storage,
        "Client",
        lambda project, credentials: built.setdefault("storage", credentials),
    )
    monkeypatch.setattr(
        google.auth,
        "default",
        lambda *a, **k: pytest.fail("ADC must not be used"),
    )
    assert triggers.service_account_client("storage") == "sa-creds"
    assert triggers.service_account_client("storage") == "sa-creds"  # cached
    assert built == {"storage": "sa-creds"}


def test_heartbeat_age_parses_the_vm_timestamp():
    trigger = FakeTrigger(["running"])
    stamp = (datetime.now(timezone.utc) - timedelta(seconds=120)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    async def read_object(name):
        return stamp + "\n"

    trigger.read_object = read_object
    age = asyncio.run(DeferrableGCSJobMonitorTrigger.heartbeat_age(trigger))
    assert 115 <= age <= 130


# ------------------------------------------------------------------ operator


def test_operator_monitor_selection(test_dag, monkeypatch):
    monkeypatch.setattr(operators, "VM_JOBS_BASE_URI", "gs://logs/vm_jobs")
    gcs = SSHGCEOperator(
        task_id="train",
        instance_name="vm",
        command="echo hi",
        base_dir="x",
        deferrable=True,
        deferrable_monitor="gcs",
        dag=test_dag,
    )
    assert (
        gcs._status_uri("manual__r:1")
        == "gs://logs/vm_jobs/dag_id=test_dag/run_id=manual__r:1/task_id=train/attempt=1"
    )
    assert gcs._status_uri("r", try_number=2, map_index=0).endswith(
        "/task_id=train/map_index=0/attempt=2"
    )
    assert gcs._gcs_job_id("r", 2, -1) == "train_r_try2"
    assert gcs._gcs_job_id("r", 1, 0) == "train_r_try1_map0"
    ssh = SSHGCEOperator(
        task_id="train_ssh",
        instance_name="vm",
        command="echo hi",
        base_dir="x",
        deferrable=True,
        dag=test_dag,
    )
    assert ssh.deferrable_monitor == "ssh" and ssh._status_uri("r") is None
    monkeypatch.setattr(operators, "VM_JOBS_BASE_URI", None)
    with pytest.raises(Exception, match="VM_JOBS_BASE_URI"):
        gcs._status_uri("r")
    with pytest.raises(ValueError):
        SSHGCEOperator(
            task_id="bad",
            instance_name="vm",
            command="echo",
            base_dir="x",
            deferrable_monitor="http",
            dag=test_dag,
        )


def test_run_deferrable_uses_the_attempt_for_vm_and_trigger(test_dag, monkeypatch):
    """The same per-attempt status_uri goes to the VM (job manager) and the trigger."""
    monkeypatch.setattr(operators, "VM_JOBS_BASE_URI", "gs://logs/vm_jobs")
    managers = []

    class FakeManager:
        def __init__(self, **kwargs):
            managers.append(kwargs)

        def run_ssh_client_command(self, command):
            return managers[-1]["job_id"] + "\n"

    monkeypatch.setattr(operators, "DeferrableSSHGCEJobManager", FakeManager)
    op = SSHGCEOperator(
        task_id="train",
        instance_name="vm",
        command="echo hi",
        base_dir="x",
        deferrable=True,
        deferrable_monitor="gcs",
        dag=test_dag,
    )
    deferred = []
    monkeypatch.setattr(
        op, "defer", lambda trigger, method_name: deferred.append(trigger)
    )
    for try_number in (1, 2):
        ti = MagicMock(try_number=try_number, map_index=-1)
        op.run_deferrable({"run_id": "manual__r", "task_instance": ti}, MagicMock())

    expected = [
        f"gs://logs/vm_jobs/dag_id=test_dag/run_id=manual__r/task_id=train/attempt={n}"
        for n in (1, 2)
    ]
    assert [m["status_uri"] for m in managers] == expected
    assert [t.status_uri for t in deferred] == expected
    assert [m["job_id"] for m in managers] == [
        "train_manual__r_try1",
        "train_manual__r_try2",
    ]


def test_run_deferrable_points_to_the_live_output(test_dag, monkeypatch):
    monkeypatch.setattr(operators, "VM_JOBS_BASE_URI", "gs://logs/vm_jobs")

    class FakeManager:
        def __init__(self, **kwargs):
            self.job_id = kwargs["job_id"]

        def run_ssh_client_command(self, command):
            return self.job_id

    monkeypatch.setattr(operators, "DeferrableSSHGCEJobManager", FakeManager)
    op = SSHGCEOperator(
        task_id="train",
        instance_name="vm",
        command="echo hi",
        deferrable=True,
        deferrable_monitor="gcs",
        dag=test_dag,
    )
    messages = []
    log = MagicMock()
    log.info.side_effect = messages.append
    monkeypatch.setattr(type(op), "log", log)
    monkeypatch.setattr(op, "defer", lambda trigger, method_name: None)
    ti = MagicMock(try_number=1, map_index=-1)
    op.run_deferrable({"run_id": "manual__r", "task_instance": ti}, MagicMock())
    text = "\n".join(messages)
    tail = "gs://logs/vm_jobs/dag_id=test_dag/run_id=manual__r/task_id=train/attempt=1/output_tail.log"
    assert f"gsutil cat '{tail}'" in text
    assert "console.cloud.google.com/storage/browser/_details/logs/vm_jobs/" in text


# ------------------------------------------------------------------ full job log


JOB_URI = "gs://logs/vm_jobs/dag_id=d/run_id=r/task_id=train/attempt=1"
LOG_OBJECT = "vm_jobs/dag_id=d/run_id=r/task_id=train/attempt=1/output.log"
FULL_LOG = b"line 1\nline 2\n"
TAIL = "TAIL ONLY"


@pytest.fixture
def gcs_operator(test_dag, monkeypatch):
    client = FakeStorageClient({("logs", LOG_OBJECT): FULL_LOG})
    monkeypatch.setattr(operators, "service_account_client", lambda kind: client)
    op = SSHGCEOperator(
        task_id="train", instance_name="vm", command="echo", dag=test_dag
    )
    messages = []
    log = MagicMock()
    for level in ("info", "warning", "error"):
        getattr(log, level).side_effect = messages.append
    monkeypatch.setattr(type(op), "log", log)
    return op, messages, client


def event(status="completed", **kwargs):
    return {
        "status": status,
        "logs": TAIL,
        "message": f"Job status: {status}",
        **kwargs,
    }


def test_completed_gcs_job_prints_the_full_log_never_the_tail(gcs_operator):
    op, messages, client = gcs_operator
    op.execute_complete({}, event(status_uri=JOB_URI))
    text = "\n".join(messages)
    assert f"Full job log: {JOB_URI}/output.log" in text
    assert "Job logs:\nline 1\nline 2" in text
    assert TAIL not in text
    assert client.calls == [{"timeout": 600}]


def test_failed_gcs_job_prints_the_full_log_never_the_tail(gcs_operator):
    op, messages, client = gcs_operator
    context = {"task_instance": MagicMock(run_id="r")}
    failed = event("error", status_uri=JOB_URI)
    with pytest.raises(Exception) as exc:
        op.execute_complete(context, failed)
    log = "\n".join(messages)
    assert "Job logs:\nline 1\nline 2" in log
    assert TAIL not in log
    assert TAIL not in str(exc.value)


def test_unreadable_full_log_gives_its_path_not_the_tail(gcs_operator, monkeypatch):
    op, messages, client = gcs_operator
    client.objects.clear()
    op.execute_complete({}, event(status_uri=JOB_URI))
    text = "\n".join(messages)
    assert f"Cannot read full job log {JOB_URI}/output.log" in text
    assert TAIL not in text


def test_ssh_job_prints_the_tail(gcs_operator):
    op, messages, client = gcs_operator
    op.execute_complete({}, event())
    assert f"Job logs: {TAIL}" in messages
    assert client.calls == []
