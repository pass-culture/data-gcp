"""Deferrable VM jobs monitored through GCS (status published by the VM, read by the
triggerer without SSH)."""

import asyncio
import os
import stat
import subprocess
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import aiohttp
import pytest
from common.hooks.gce import DeferrableSSHGCEJobManager, vm_job_status_uri
from common.operators import gce as operators
from common.operators.gce import SSHGCEOperator
from common.triggers import gce as triggers
from common.triggers.gce import DeferrableGCSJobMonitorTrigger

FAKE_GSUTIL = """#!/bin/bash
# gsutil -q cp SRC gs://bucket/path, written under $FAKE_GCS/bucket/path
shift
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


def submit_job(tmp_path, command, heartbeat_interval=1, gsutil_script=FAKE_GSUTIL):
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
    assert "hello" in (published / "output_tail").read_text()
    assert "done" in (published / "output.log").read_text()
    assert (published / "heartbeat").exists()
    # local files as with the SSH monitor
    assert (local / "status").read_text().strip() == "completed"
    assert (local / "pid").read_text().strip().isdigit()


def test_vm_publishes_failed_with_the_log_tail(tmp_path):
    published, _ = run_job(tmp_path, "sh -c 'echo boom; exit 3'")
    assert wait_final_status(published) == "failed"
    assert "boom" in (published / "output_tail").read_text()


def test_submission_fails_when_the_vm_cannot_write_the_status(tmp_path):
    out, published, local = submit_job(
        tmp_path, "sh -c 'echo never'", gsutil_script="#!/bin/bash\nexit 1\n"
    )
    assert out.returncode == 1
    assert "status_upload_failed" in out.stdout and STATUS_URI in out.stdout
    assert (local / "status").read_text().strip() == "failed"
    assert not (local / "pid").exists()  # the job was never started


def test_later_upload_errors_do_not_fail_the_job(tmp_path):
    # Only "status" uploads succeed: heartbeat, output_tail and output.log fail
    only_status = FAKE_GSUTIL.replace(
        "shift\nshift\n",
        'shift\nshift\ncase "$2" in */status) ;; *) exit 1 ;; esac\n',
    )
    published, local = run_job(
        tmp_path, "sh -c 'echo hello'", gsutil_script=only_status
    )
    assert wait_final_status(published) == "completed"
    assert not (published / "output.log").exists()
    assert (local / "status").read_text().strip() == "completed"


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
        if name == "output_tail":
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


def test_read_object_returns_none_when_missing(monkeypatch):
    class FakeStorage:
        async def download(self, bucket, name):
            raise aiohttp.ClientResponseError(MagicMock(), (), status=404)

    async def fake_client(self, session):
        return FakeStorage()

    monkeypatch.setattr(triggers.GCSAsyncHook, "get_storage_client", fake_client)
    monkeypatch.setattr(triggers.GCSAsyncHook, "__init__", lambda self, **kw: None)
    trigger = FakeTrigger(["running"])
    assert (
        asyncio.run(DeferrableGCSJobMonitorTrigger.read_object(trigger, "status"))
        is None
    )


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
