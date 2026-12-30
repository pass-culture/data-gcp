import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

import googleapiclient.discovery
from airflow.providers.google.cloud.hooks.compute_ssh import ComputeEngineSSHHook
from airflow.triggers.base import BaseTrigger, TriggerEvent
from common.config import (
    GCP_PROJECT_ID,
    SSH_HOOK_MAX_RETRIES,
    SSH_USER,
    USE_INTERNAL_IP,
)
from common.hooks.gce import DeferrableSSHGCEJobManager, GCEHook
from google.api_core.exceptions import NotFound
from google.auth import compute_engine
from google.cloud import storage
from googleapiclient.errors import HttpError


class GCEInstanceRunningTrigger(BaseTrigger):
    """Polls a (flex-start) GCE instance until it reaches RUNNING.

    Used by the deferrable ``StartGCEOperator`` so the Airflow worker slot is
    freed while a DWS flex-start request sits queued in PENDING waiting for GPU
    capacity (which can take up to the configured ``request_valid_for_duration``,
    max 2h).
    """

    TERMINAL_STATES = GCEHook.TERMINAL_STATES
    FATAL_HTTP_STATUSES = {401, 403}

    def __init__(
        self,
        instance_name: str,
        zone: str,
        poll_interval: int = 120,
        deadline: float = 0.0,
    ):
        super().__init__()
        self.instance_name = instance_name
        self.zone = zone
        self.poll_interval = poll_interval
        # Absolute epoch deadline (not a relative timeout): this survives a
        # triggerer restart, which re-instantiates the trigger from `serialize()`
        # and would otherwise silently reset a relative-duration countdown.
        self.deadline = deadline

    def serialize(self) -> Tuple[str, Dict[str, Any]]:
        return (
            self.__class__.__module__ + "." + self.__class__.__name__,
            {
                "instance_name": self.instance_name,
                "zone": self.zone,
                "poll_interval": self.poll_interval,
                "deadline": self.deadline,
            },
        )

    def _handle_http_error(self, exc) -> TriggerEvent | None:
        """Handles HTTP errors during polling, distinguishing between fatal and transient errors."""
        if exc.resp is not None and exc.resp.status in self.FATAL_HTTP_STATUSES:
            return TriggerEvent(
                {
                    "status": "error",
                    "instance": self.instance_name,
                    "message": f"Failed to check status of {self.instance_name}: {exc}",
                }
            )

        self.log.warning(
            f"Transient error checking {self.instance_name} status: {exc}. Retrying."
        )
        if time.time() > self.deadline:
            return TriggerEvent(
                {
                    "status": "error",
                    "instance": self.instance_name,
                    "message": (
                        f"Timed out waiting for {self.instance_name} to "
                        "reach RUNNING (last check failed with a transient error)."
                    ),
                }
            )
        return None

    def _evaluate_status(self, instance) -> TriggerEvent | None:
        """Evaluates the state of the GCE instance and returns a TriggerEvent if terminal."""
        if instance is None:
            return TriggerEvent(
                {
                    "status": "error",
                    "instance": self.instance_name,
                    "message": (
                        f"Instance {self.instance_name} no longer exists: the "
                        "flex-start request likely expired without securing capacity."
                    ),
                }
            )

        status = instance.get("status")
        self.log.info(f"Instance {self.instance_name} status: {status}")

        if status == "RUNNING":
            return TriggerEvent(
                {"status": "running_ok", "instance": self.instance_name}
            )

        if status in self.TERMINAL_STATES:
            return TriggerEvent(
                {
                    "status": "error",
                    "instance": self.instance_name,
                    "message": (
                        f"Instance {self.instance_name} reached terminal state "
                        f"{status} before RUNNING; flex-start failed to secure capacity."
                    ),
                }
            )

        if time.time() > self.deadline:
            return TriggerEvent(
                {
                    "status": "error",
                    "instance": self.instance_name,
                    "message": f"Timed out waiting for {self.instance_name} to reach RUNNING (last status: {status}).",
                }
            )
        return None

    async def run(self):
        loop = asyncio.get_event_loop()

        # Build the hook once. Because the underlying googleapiclient transport is
        # thread-unsafe, we pin it to a dedicated single-threaded executor to
        # prevent cross-thread access and native crashes in the shared triggerer pool.
        hook = GCEHook(gce_zone=self.zone)
        executor = ThreadPoolExecutor(max_workers=1)
        try:
            while True:
                try:
                    instance = await loop.run_in_executor(
                        executor, hook.get_instance, self.instance_name
                    )
                except HttpError as exc:
                    event = self._handle_http_error(exc)
                    if event:
                        yield event
                        return
                    await asyncio.sleep(self.poll_interval)
                    continue

                event = self._evaluate_status(instance)
                if event:
                    yield event
                    return

                await asyncio.sleep(self.poll_interval)
        finally:
            hook.close()
            executor.shutdown(wait=False)


class DeferrableSSHJobMonitorTrigger(BaseTrigger):
    """
    Trigger that monitors a remote SSH job on a GCE instance and emits TriggerEvent.
    """

    def __init__(
        self,
        task_id: str,
        instance_name: str,
        zone: str,
        run_id: str,
        poll_interval: int = 300,
        max_log_length: int = 5000,
    ):
        self.task_id = task_id
        self.instance_name = instance_name
        self.zone = zone
        self.run_id = run_id
        self.poll_interval = poll_interval
        self.max_log_length = max_log_length

    def serialize(self) -> Tuple[str, Dict[str, Any]]:
        return (
            self.__class__.__module__ + "." + self.__class__.__name__,
            {
                "task_id": self.task_id,
                "instance_name": self.instance_name,
                "zone": self.zone,
                "run_id": self.run_id,
                "poll_interval": self.poll_interval,
            },
        )

    @staticmethod
    def get_hook(instance_name, zone):
        return ComputeEngineSSHHook(
            instance_name=instance_name,
            zone=zone,
            project_id=GCP_PROJECT_ID,
            use_internal_ip=USE_INTERNAL_IP,
            use_iap_tunnel=True,
            use_oslogin=False,
            user=SSH_USER,
            gcp_conn_id="google_cloud_default",
            expire_time=300,
            max_retries=SSH_HOOK_MAX_RETRIES,
        )

    async def run(self):
        """
        Polls the SSH job status until completion, failure, interruption, or timeout,
        yielding a TriggerEvent on each check.
        """
        self.log.info(
            f"Running job {self.run_id} on instance {self.instance_name} in zone {self.zone}"
        )
        hook = self.get_hook(self.instance_name, self.zone)
        job_manager = DeferrableSSHGCEJobManager(
            task_id=self.task_id,
            run_id=self.run_id,
            task_instance=self.task_instance,
            hook=hook,
            environment={},
        )
        try:
            while True:
                try:
                    self.log.info(f"Checking job {self.run_id} status")
                    deferrable_status = await job_manager.run_ssh_status_check_command()
                    self.log.info(
                        f"\t\t Deferrable job {self.run_id} STATUS: {deferrable_status.status}"
                    )

                    # Retry once on "directory not found" to guard against transient
                    # filesystem visibility delays at trigger startup.
                    if (
                        deferrable_status.status == "failed"
                        and "Job directory not found" in deferrable_status.output
                    ):
                        self.log.warning(
                            f"Job directory not found for {self.run_id}, retrying in 30s "
                            f"(transient filesystem visibility or triggerer restart)"
                        )
                        await asyncio.sleep(30)
                        deferrable_status = (
                            await job_manager.run_ssh_status_check_command()
                        )
                        self.log.info(
                            f"\t\t Deferrable job {self.run_id} STATUS after retry: {deferrable_status.status}"
                        )

                    # Job finished
                    if deferrable_status.status in {
                        "completed",
                        "failed",
                        "interrupted",
                    }:
                        # attempt cleanup
                        try:
                            await job_manager.run_ssh_cleanup_command()
                        except Exception as cleanup_err:
                            self.log.warning(f"Cleanup failed: {cleanup_err}")
                        truncated_logs = self._truncate(
                            deferrable_status.logs, self.max_log_length
                        )
                        yield TriggerEvent(
                            {
                                "status": "completed"
                                if deferrable_status.status == "completed"
                                else "error",
                                "run_id": self.run_id,
                                "instance": self.instance_name,
                                "logs": truncated_logs,
                            }
                        )
                        break

                except Exception as exc:
                    self.log.error(f"Error monitoring job {self.run_id}: {exc}")
                    yield TriggerEvent(
                        {
                            "status": "error",
                            "run_id": self.run_id,
                            "message": str(exc),
                        }
                    )
                    break

                await asyncio.sleep(self.poll_interval)

        finally:
            # Cleanup regardless of success or failure
            try:
                await job_manager.run_ssh_cleanup_command()
            except Exception as cleanup_err:
                self.log.warning(f"Cleanup failed in finally: {cleanup_err}")
            job_manager = None
            hook = None

    @staticmethod
    def _truncate(text: str, length: int) -> str:
        """Return only the last `length` characters of text."""
        return text[-length:] if len(text) > length else text


# One thread for the rare Compute API calls of DeferrableGCSJobMonitorTrigger (only when
# a heartbeat is stale), shared by every trigger of the triggerer.
_VM_STATUS_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="vm_status")
# Threads of the small GCS reads of DeferrableGCSJobMonitorTrigger, shared by every
# trigger of the triggerer.
_GCS_EXECUTOR = ThreadPoolExecutor(max_workers=8, thread_name_prefix="vm_job_gcs")
_sa_clients: Dict[str, Any] = {}


def service_account_client(kind: str) -> Any:
    """GCS ("storage") or Compute ("compute") client authenticated as the triggerer's
    service account (Workload Identity), read from the metadata server. Not through
    Application Default Credentials: the SSH triggers of the same process
    (provide_authorized_gcloud) briefly point CLOUDSDK_CONFIG, process-wide, to a
    temporary folder, and an ADC lookup at that moment fails with "No such file or
    directory: '/tmp/tmp.../application_default_credentials.json'". One client per kind
    for the process."""
    if kind not in _sa_clients:
        credentials = compute_engine.Credentials()
        if kind == "storage":
            _sa_clients[kind] = storage.Client(
                project=GCP_PROJECT_ID, credentials=credentials
            )
        else:
            _sa_clients[kind] = googleapiclient.discovery.build(
                "compute", "v1", credentials=credentials, cache_discovery=False
            )
    return _sa_clients[kind]


class DeferrableGCSJobMonitorTrigger(BaseTrigger):
    """Monitors a remote job that publishes its state to GCS (see
    DeferrableSSHGCEJobManager with ``status_uri``): reads small objects with a GCS
    client authenticated as the triggerer's service account, without SSH, subprocess or
    SSH key, so a monitored job costs the triggerer almost nothing. Emits the same TriggerEvent payload as
    DeferrableSSHJobMonitorTrigger, plus ``status_uri`` so that the operator can print
    the full ``output.log``.

    Each poll: final status (completed / failed / interrupted) -> event with the log
    tail; status still "running" with a heartbeat older than ``stale_after`` seconds ->
    asks the Compute API whether the VM still runs (error if not, or if the heartbeat is
    older than ``stale_limit``); no status object after ``not_found_retries`` polls ->
    error.
    """

    FINAL_STATUSES = {"completed", "failed", "interrupted"}

    def __init__(
        self,
        task_id: str,
        instance_name: str,
        zone: str,
        run_id: str,
        status_uri: str,
        poll_interval: int = 300,
        stale_after: int = 900,
        stale_limit: int = 3600,
        not_found_retries: int = 3,
        max_log_length: int = 5000,
    ):
        super().__init__()
        self.task_id = task_id
        self.instance_name = instance_name
        self.zone = zone
        self.run_id = run_id
        self.status_uri = status_uri.rstrip("/")
        self.poll_interval = poll_interval
        self.stale_after = stale_after
        self.stale_limit = stale_limit
        self.not_found_retries = not_found_retries
        self.max_log_length = max_log_length

    def serialize(self) -> Tuple[str, Dict[str, Any]]:
        return (
            self.__class__.__module__ + "." + self.__class__.__name__,
            {
                "task_id": self.task_id,
                "instance_name": self.instance_name,
                "zone": self.zone,
                "run_id": self.run_id,
                "status_uri": self.status_uri,
                "poll_interval": self.poll_interval,
                "stale_after": self.stale_after,
                "stale_limit": self.stale_limit,
                "not_found_retries": self.not_found_retries,
                "max_log_length": self.max_log_length,
            },
        )

    async def read_object(self, name: str) -> Optional[str]:
        """Text of <status_uri>/<name>, or None if it does not exist (yet)."""
        bucket, _, prefix = self.status_uri.removeprefix("gs://").partition("/")

        def download() -> Optional[bytes]:
            blob = (
                service_account_client("storage")
                .bucket(bucket)
                .blob(f"{prefix}/{name}")
            )
            try:
                return blob.download_as_bytes()
            except NotFound:
                return None

        data = await asyncio.get_running_loop().run_in_executor(_GCS_EXECUTOR, download)
        return None if data is None else data.decode("utf-8", errors="replace")

    async def instance_status(self) -> Optional[str]:
        """Compute Engine status of the job's VM (e.g. RUNNING), None if not found."""

        def get_status():
            try:
                info = (
                    service_account_client("compute")
                    .instances()
                    .get(
                        project=GCP_PROJECT_ID,
                        zone=self.zone,
                        instance=self.instance_name,
                    )
                    .execute()
                )
            except HttpError as exc:
                if exc.resp.status == 404:
                    return None
                raise
            return info.get("status")

        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_VM_STATUS_EXECUTOR, get_status)

    async def heartbeat_age(self) -> Optional[float]:
        """Seconds since the VM's last heartbeat, None without a readable one."""
        heartbeat = await self.read_object("heartbeat")
        if not heartbeat:
            return None
        try:
            last = datetime.strptime(heartbeat.strip(), "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=timezone.utc
            )
        except ValueError:
            return None
        return (datetime.now(timezone.utc) - last).total_seconds()

    def _event(self, status: str, logs: str = "", message: str = "") -> TriggerEvent:
        return TriggerEvent(
            {
                "status": "completed" if status == "completed" else "error",
                "run_id": self.run_id,
                "instance": self.instance_name,
                "logs": self._truncate(logs, self.max_log_length),
                "message": message,
                "status_uri": self.status_uri,
            }
        )

    async def run(self):
        self.log.info(
            f"Monitoring job {self.run_id} on {self.instance_name} through {self.status_uri}"
        )
        missing_polls = 0
        while True:
            try:
                status = (await self.read_object("status") or "").strip()
                if not status:
                    missing_polls += 1
                    if missing_polls > self.not_found_retries:
                        yield self._event(
                            "error",
                            message=f"No job status at {self.status_uri}/status "
                            f"after {missing_polls} checks",
                        )
                        return
                elif status in self.FINAL_STATUSES:
                    self.log.info(f"Job {self.run_id} STATUS: {status}")
                    logs = await self.read_object("output_tail.log") or ""
                    yield self._event(
                        status, logs=logs, message=f"Job status: {status}"
                    )
                    return
                else:
                    missing_polls = 0
                    age = await self.heartbeat_age()
                    self.log.info(
                        f"Job {self.run_id} STATUS: {status}, heartbeat age: {age}"
                    )
                    if age is not None and age > self.stale_after:
                        vm_status = await self.instance_status()
                        if vm_status != "RUNNING":
                            logs = await self.read_object("output_tail.log") or ""
                            yield self._event(
                                "error",
                                logs=logs,
                                message=f"VM {self.instance_name} is "
                                f"{vm_status or 'gone'}; last heartbeat {age:.0f}s ago",
                            )
                            return
                        if age > self.stale_limit:
                            yield self._event(
                                "error",
                                message=f"No heartbeat for {age:.0f}s while VM "
                                f"{self.instance_name} is RUNNING",
                            )
                            return
            except Exception as exc:
                self.log.error(f"Error monitoring job {self.run_id}: {exc}")
                yield self._event("error", message=str(exc))
                return
            await asyncio.sleep(self.poll_interval)

    @staticmethod
    def _truncate(text: str, length: int) -> str:
        """Return only the last `length` characters of text."""
        return text[-length:] if len(text) > length else text
