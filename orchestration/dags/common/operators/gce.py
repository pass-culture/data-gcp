import shlex
import subprocess
import time
import typing as t
from datetime import datetime

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.providers.google.cloud.hooks.compute_ssh import ComputeEngineSSHHook
from common.config import (
    DEFERRABLE_MONITOR,
    ENV_SHORT_NAME,
    ENVIRONMENT_NAME,
    GCE_BASE_PREFIX,
    GCE_ZONE,
    GCP_PROJECT_ID,
    LOCAL_ENV,
    SSH_HOOK_MAX_RETRIES,
    SSH_USER,
    USE_INTERNAL_IP,
    UV_VERSION,
    VM_JOBS_BASE_URI,
)
from common.hooks.gce import (
    DeferrableSSHGCEJobManager,
    GCEHook,
    SSHGCEJobManager,
    gcs_console_url,
    vm_job_status_uri,
)
from common.hooks.image import MACHINE_TYPE
from common.hooks.network import BASE_NETWORK_LIST, GKE_NETWORK_LIST
from common.triggers.gce import (
    DeferrableGCSJobMonitorTrigger,
    DeferrableSSHJobMonitorTrigger,
    GCEInstanceRunningTrigger,
    service_account_client,
)


def _clean_optional_template(value: t.Optional[str]) -> t.Optional[str]:
    """Normalize a rendered optional template field to None when unset.

    A Param defaulting to None renders through Jinja as the literal string
    "None", which is truthy and would otherwise be treated as a real value.
    """
    if value is None:
        return None
    value = str(value).strip()
    if value.lower() in ("", "none", "null"):
        return None
    return value


def parse_duration_to_seconds(value: t.Union[str, int, None]) -> t.Optional[int]:
    """Parse a duration into seconds.

    Accepts an int (seconds), a plain numeric string ("3600"), or a compound
    duration string like "1d2h3m4s", "12h", "90m". Returns None for empty input.
    """
    if value is None or value == "":
        return None
    if isinstance(value, int):
        return value
    value = str(value).strip()
    if value.isdigit():
        return int(value)
    units = {"d": 86400, "h": 3600, "m": 60, "s": 1}
    total = 0
    num = ""
    matched = False
    for char in value:
        if char.isdigit():
            num += char
        elif char in units and num:
            total += int(num) * units[char]
            num = ""
            matched = True
        else:
            raise ValueError(f"Invalid duration string: {value!r}")
    if num:  # trailing bare number is treated as seconds
        total += int(num)
        matched = True
    if not matched:
        raise ValueError(f"Invalid duration string: {value!r}")
    return total


class StartGCEOperator(BaseOperator):
    template_fields = [
        "instance_name",
        "instance_type",
        "preemptible",
        "disk_size_gb",
        "labels",
        "use_gke_network",
        "gce_zone",
        "gpu_type",
        "gpu_count",
        "additional_scopes",
        "provisioning_model",
        "max_run_duration",
        "request_valid_for_duration",
        "reservation_name",
        "deferrable",
        "poll_interval",
    ]

    def __init__(
        self,
        instance_name: str,
        instance_type: str = "n1-standard-1",
        preemptible: bool = False,
        disk_size_gb: str = "100",
        labels={},
        use_gke_network: bool = False,
        gce_zone: str = "europe-west1-b",
        gpu_type: t.Optional[str] = None,
        gpu_count: int = 0,
        additional_scopes: t.List[str] = None,
        provisioning_model: str = "STANDARD",
        max_run_duration: t.Union[str, int, None] = None,
        request_valid_for_duration: t.Union[str, int, None] = None,
        reservation_name: t.Optional[str] = None,
        # deferrable only affects FLEX_START requests: Defaults to True
        deferrable: bool = True,
        poll_interval: int = 180,
        *args,
        **kwargs,
    ):
        super(StartGCEOperator, self).__init__(*args, **kwargs)
        self.instance_name = f"{GCE_BASE_PREFIX}-{instance_name}"
        self.instance_type = instance_type
        self.preemptible = preemptible
        self.gpu_type = gpu_type
        self.gpu_count = gpu_count
        self.disk_size_gb = disk_size_gb
        self.labels = labels
        self.use_gke_network = use_gke_network
        self.gce_zone = gce_zone
        self.additional_scopes = additional_scopes or []
        self.provisioning_model = provisioning_model
        self.max_run_duration = max_run_duration
        self.request_valid_for_duration = request_valid_for_duration
        self.reservation_name = reservation_name
        self.deferrable = deferrable
        self.poll_interval = poll_interval

    def execute(self, context) -> None:
        self.gpu_count = int(self.gpu_count)
        image_type = MACHINE_TYPE["cpu"] if self.gpu_count == 0 else MACHINE_TYPE["gpu"]
        gce_networks = (
            GKE_NETWORK_LIST if self.use_gke_network is True else BASE_NETWORK_LIST
        )
        is_flex_start = (self.provisioning_model or "STANDARD").upper() == "FLEX_START"
        max_run_seconds = parse_duration_to_seconds(self.max_run_duration)
        request_valid_seconds = parse_duration_to_seconds(
            self.request_valid_for_duration
        )
        with GCEHook(
            source_image_type=image_type,
            disk_size_gb=self.disk_size_gb,
            gce_networks=gce_networks,
            gce_zone=self.gce_zone,
            additional_scopes=self.additional_scopes,
        ) as hook:
            # For deferrable FLEX_START, submit asynchronously and hand off to the trigger
            # to free the worker slot. Otherwise, start_vm blocks until the VM is RUNNING.
            already_running = hook.start_vm(
                self.instance_name,
                self.instance_type,
                preemptible=self.preemptible,
                labels=self.labels,
                gpu_type=self.gpu_type,
                gpu_count=self.gpu_count,
                provisioning_model=self.provisioning_model,
                max_run_duration_seconds=max_run_seconds,
                request_valid_for_duration_seconds=request_valid_seconds,
                reservation_name=_clean_optional_template(self.reservation_name),
                wait_for_running=not (is_flex_start and self.deferrable),
            )

        if is_flex_start and self.deferrable and not already_running:
            # Set an absolute deadline as a worst-case backstop using GCP's hard queue cap.
            # DWS handles the requested timeout natively, while the absolute timestamp
            # ensures the timeout survives triggerer restarts without resetting.
            deadline = (
                time.time()
                + GCEHook.FLEX_START_MAX_QUEUE_SECONDS
                + GCEHook.BOOT_MARGIN_SECONDS
            )
            self.log.info(
                f"Flex-start request for {self.instance_name} submitted; deferring "
                "until the instance reaches RUNNING."
            )
            self.defer(
                trigger=GCEInstanceRunningTrigger(
                    instance_name=self.instance_name,
                    zone=self.gce_zone,
                    poll_interval=self.poll_interval,
                    deadline=deadline,
                ),
                method_name="execute_complete",
            )

    def execute_complete(
        self, context: t.Dict[str, t.Any], event: t.Optional[t.Dict[str, t.Any]] = None
    ) -> None:
        if event is None:
            raise AirflowException("No event received in trigger callback")
        if event.get("status") == "running_ok":
            self.log.info(f"Instance {event.get('instance')} is RUNNING.")
            return
        raise AirflowException(
            event.get("message", "Flex-start instance failed to start")
        )


class CleanGCEOperator(BaseOperator):
    template_fields = [
        "timeout_in_minutes",
    ]

    def __init__(
        self,
        timeout_in_minutes: int,
        job_type: str,
        *args,
        **kwargs,
    ):
        super(CleanGCEOperator, self).__init__(*args, **kwargs)
        self.timeout_in_minutes = timeout_in_minutes
        self.job_type = job_type

    def execute(self, context) -> None:
        with GCEHook() as hook:
            hook.delete_instances(
                job_type=self.job_type, timeout_in_minutes=self.timeout_in_minutes
            )


class DeleteGCEOperator(BaseOperator):
    template_fields = ["instance_name", "gce_zone"]

    def __init__(
        self,
        instance_name: str,
        gce_zone: str = GCE_ZONE,
        *args,
        **kwargs,
    ):
        # Set default priority weight and weight rule for delete operations
        kwargs.setdefault("priority_weight", 1000)
        kwargs.setdefault("weight_rule", "absolute")
        super(DeleteGCEOperator, self).__init__(*args, **kwargs)
        self.instance_name = f"{GCE_BASE_PREFIX}-{instance_name}"
        self.gce_zone = gce_zone

    def execute(self, context):
        # Delete in the zone the VM was created in: deleting in the wrong zone
        # 404s silently and leaves a billable instance running.
        with GCEHook(gce_zone=self.gce_zone) as hook:
            hook.delete_vm(self.instance_name)


class StopGCEOperator(BaseOperator):
    template_fields = ["instance_name", "gce_zone"]

    def __init__(
        self,
        instance_name: str,
        gce_zone: str = GCE_ZONE,
        *args,
        **kwargs,
    ):
        super(StopGCEOperator, self).__init__(*args, **kwargs)
        self.instance_name = f"{GCE_BASE_PREFIX}-{instance_name}"
        self.gce_zone = gce_zone

    def execute(self, context):
        with GCEHook(gce_zone=self.gce_zone) as hook:
            hook.stop_vm(self.instance_name)


class BaseSSHGCEOperator(BaseOperator):
    template_fields = [
        "instance_name",
        "command",
        "environment",
        "gce_zone",
        "deferrable",
        "poll_interval",
    ]

    def __init__(
        self,
        instance_name: str,
        command: str,
        environment: t.Dict[str, str] = {},
        gce_zone=GCE_ZONE,
        deferrable: bool = False,
        poll_interval: int = 300,
        deferrable_monitor: t.Optional[str] = None,
        *args,
        **kwargs,
    ):
        """deferrable_monitor (deferrable mode only): how the triggerer follows the job.
        "ssh": reads its status over SSH (IAP tunnel) at each poll; "gcs": the VM
        publishes its status to VM_JOBS_BASE_URI and the triggerer reads it from GCS
        (no SSH from the triggerer). Default: DEFERRABLE_MONITOR ("gcs", or "ssh" without VM_JOBS_BASE_URI)."""
        self.instance_name = f"{GCE_BASE_PREFIX}-{instance_name}"
        self.command = command
        self.environment = environment
        self.gce_zone = gce_zone
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.deferrable_monitor = deferrable_monitor or DEFERRABLE_MONITOR
        if self.deferrable_monitor not in ("ssh", "gcs"):
            raise ValueError(
                f"deferrable_monitor must be 'ssh' or 'gcs', got {self.deferrable_monitor!r}"
            )
        super(BaseSSHGCEOperator, self).__init__(*args, **kwargs)

    def execute(self, context):
        ssh_hook = ComputeEngineSSHHook(
            instance_name=self.instance_name,
            zone=self.gce_zone,
            project_id=GCP_PROJECT_ID,
            use_internal_ip=USE_INTERNAL_IP,
            use_iap_tunnel=True,
            use_oslogin=False,
            user=SSH_USER,
            gcp_conn_id="google_cloud_default",
            expire_time=300,
            max_retries=SSH_HOOK_MAX_RETRIES,
        )
        self.log.info(
            f"Connecting to instance {self.instance_name} in zone {self.gce_zone} with project {GCP_PROJECT_ID}"
        )
        if self.deferrable:
            return self.run_deferrable(context, ssh_hook)
        else:
            return self.run_sync(context, ssh_hook)

    def _run_gcloud_ssh(self, context) -> str:
        """Execute SSH command on GCE instance via gcloud CLI.

        Used for local development where ComputeEngineSSHHook may fail due to
        SSH key propagation and IAP tunnel auth issues. gcloud compute ssh
        handles key management, IAP tunneling, and authentication natively
        using the developer's own gcloud credentials.
        """
        self.log.info(f"Running command:\n{self.command}")

        gcloud_cmd = [
            "gcloud",
            "compute",
            "ssh",
            f"{SSH_USER}@{self.instance_name}",
            f"--project={GCP_PROJECT_ID}",
            f"--zone={self.gce_zone}",
            "--tunnel-through-iap",
            "--quiet",
            "--",
            "bash",
            "-s",
        ]

        process = subprocess.Popen(
            gcloud_cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

        # Send the full command via stdin
        process.stdin.write(self.command)
        process.stdin.close()

        # Stream output line by line to the task log
        output_lines = []
        for line in process.stdout:
            line = line.rstrip("\n")
            self.log.info(line)
            output_lines.append(line)

        return_code = process.wait()
        output = "\n".join(output_lines)

        # Push results to XCom for compatibility with SSHGCEJobManager
        task_instance = context.get("task_instance")
        if task_instance:
            task_instance.xcom_push(key="ssh_exit", value=return_code)
            lines = output.split("\n")
            if len(lines) == 0:
                result = ""
            elif len(lines) == 1:
                result = lines[0]
            elif len(lines[-1]) > 0:
                result = lines[-1]
            else:
                result = lines[-2]
            task_instance.xcom_push(key="result", value=result)

        if return_code != 0:
            raise AirflowException(f"SSH command failed with exit code {return_code}")

        return output

    def run_sync(self, context, ssh_hook: ComputeEngineSSHHook):
        job_manager = SSHGCEJobManager(
            task_id=self.task_id,
            task_instance=context["task_instance"],
            hook=ssh_hook,
            environment=self.environment,
        )
        self.log.info(f"Running command: {self.command}")
        return job_manager.run_ssh_client_command(self.command)

    def _status_uri(
        self, run_id: str, try_number: int = 1, map_index: int = -1
    ) -> t.Optional[str]:
        """gs:// folder where the VM publishes the job state ("gcs" monitor), else None.
        One folder per task-instance attempt, laid out like Airflow task logs."""
        if self.deferrable_monitor != "gcs":
            return None
        if not VM_JOBS_BASE_URI:
            raise AirflowException(
                "deferrable_monitor='gcs' needs VM_JOBS_BASE_URI (Airflow remote logs "
                "bucket or VM_JOBS_BASE_URI env var)"
            )
        return vm_job_status_uri(
            VM_JOBS_BASE_URI,
            dag_id=self.dag_id,
            run_id=run_id,
            task_id=self.task_id,
            try_number=try_number,
            map_index=map_index,
        )

    def _gcs_job_id(self, run_id: str, try_number: int, map_index: int) -> str:
        """Per-attempt job folder name on the VM ("gcs" monitor only), so an older
        attempt still running there cannot overwrite this attempt's files."""
        job_id = f"{self.task_id}_{run_id}_try{try_number}"
        return f"{job_id}_map{map_index}" if map_index >= 0 else job_id

    def run_deferrable(self, context, ssh_hook: ComputeEngineSSHHook):
        run_id = str(context.get("run_id", datetime.now().strftime("%Y%m%d%H%M%S")))
        task_instance = context["task_instance"]
        try_number = int(getattr(task_instance, "try_number", None) or 1)
        map_index = getattr(task_instance, "map_index", -1)
        map_index = -1 if map_index is None else int(map_index)
        status_uri = self._status_uri(run_id, try_number, map_index)
        job_manager = DeferrableSSHGCEJobManager(
            task_id=self.task_id,
            run_id=run_id,
            task_instance=task_instance,
            hook=ssh_hook,
            environment=self.environment,
            status_uri=status_uri,
            job_id=(
                self._gcs_job_id(run_id, try_number, map_index) if status_uri else None
            ),
        )
        self.log.info(f"Running command: {self.command}")
        result = job_manager.run_ssh_client_command(self.command)
        job_id = result.strip() if result else None

        if not job_id:
            raise AirflowException("Failed to get job ID after submission")

        # Defer to trigger for monitoring
        self.log.info(f"Job {job_id} submitted, deferring to trigger for monitoring")
        if status_uri:
            self.log.info(f"Job state published to {status_uri}")
            self._log_live_output_links(status_uri)
            trigger = DeferrableGCSJobMonitorTrigger(
                task_id=self.task_id,
                instance_name=self.instance_name,
                zone=self.gce_zone,
                run_id=run_id,
                status_uri=status_uri,
                poll_interval=self.poll_interval,
            )
        else:
            trigger = DeferrableSSHJobMonitorTrigger(
                task_id=self.task_id,
                instance_name=self.instance_name,
                zone=self.gce_zone,
                run_id=run_id,
                poll_interval=self.poll_interval,
            )
        self.defer(trigger=trigger, method_name="execute_complete")

    def execute_complete(
        self, context: t.Dict[str, t.Any], event: t.Optional[t.Dict[str, t.Any]] = None
    ) -> None:
        """
        Callback for when the trigger fires - returns immediately.
        Relies on trigger to throw an exception, otherwise it assumes execution was
        successful.
        """
        if event is None:
            raise AirflowException("No event received in trigger callback")
        self.log.info(
            "Executing complete for job "
            f"{ {k: v for k, v in event.items() if k != 'logs'} }"
        )

        status = event.get("status", "error")
        message = event.get("message", "")
        status_uri = event.get("status_uri")
        if status_uri:
            # "gcs" monitor: the full output.log, never the tail
            self._log_full_job_output(status_uri)
            logs = ""
        else:
            # "ssh" monitor: only the tail is available
            logs = event.get("logs", "")

        if status == "completed":
            self.log.info("Job completed successfully")
            if logs:
                self.log.info(f"Job logs: {logs}")
            if message:
                self.log.info(f"Job message: {message}")
            return
        elif status == "running":
            # This shouldn't happen as we only get here after the trigger is done
            raise AirflowException("Got running status in trigger callback")
        else:
            self.log.error(
                f"Job {context['task_instance'].run_id} failed with status {status}"
            )
            error_msg = message if message else "Job failed"
            if logs:
                error_msg += f"\nLogs: {logs}"
            raise AirflowException(error_msg)

    def _log_live_output_links(self, status_uri: str) -> None:
        """Where to read the output of the running job ("gcs" monitor): the VM
        refreshes output_tail.log (last 1000 lines) with each heartbeat, and publishes the
        full output.log when the job ends."""
        tail_uri = f"{status_uri}/output_tail.log"
        self.log.info(
            "Live job output (last 1000 lines, refreshed every minute):\n"
            f"  console: {gcs_console_url(tail_uri, GCP_PROJECT_ID)}\n"
            f"  shell:   gsutil cat '{tail_uri}'\n"
            f"Full output, once the job ends: {status_uri}/output.log"
        )

    def _log_full_job_output(self, status_uri: str) -> None:
        """Print, in one go, the job's full output.log that the VM published under
        status_uri ("gcs" monitor) before its final status, with its gs:// path. Read
        as the worker's service account (not ADC, see service_account_client); the GCS
        client retries transient errors; if it still fails, only the path is printed."""
        log_uri = f"{status_uri.rstrip('/')}/output.log"
        bucket, _, object_name = log_uri.removeprefix("gs://").partition("/")
        try:
            data = (
                service_account_client("storage")
                .bucket(bucket)
                .blob(object_name)
                .download_as_bytes(timeout=600)
            )
        except Exception as exc:
            self.log.warning(f"Cannot read full job log {log_uri}: {exc}")
            return
        self.log.info(f"Full job log: {log_uri}")
        self.log.info(f"Job logs:\n{data.decode('utf-8', errors='replace')}")


class SSHGCEOperator(BaseSSHGCEOperator):
    template_fields = ["base_dir"] + BaseSSHGCEOperator.template_fields

    DEFAULT_EXPORT = {
        "ENV_SHORT_NAME": ENV_SHORT_NAME,
        "GCP_PROJECT_ID": GCP_PROJECT_ID,
        "ENVIRONMENT_NAME": ENVIRONMENT_NAME,
    }

    UV_EXPORT = {**DEFAULT_EXPORT, "PATH": "$HOME/.local/bin:$PATH"}

    def __init__(
        self,
        instance_name: str,
        command: str,
        base_dir: str = None,
        environment: t.Dict[str, str] = {},
        deferrable: bool = False,
        poll_interval: int = 300,
        *args,
        **kwargs,
    ):
        self.base_dir = base_dir
        self.environment = environment
        self.command = command
        self.instance_name = instance_name
        self.deferrable = deferrable
        self.poll_interval = poll_interval

        super(SSHGCEOperator, self).__init__(
            instance_name=self.instance_name,
            command=self.command,
            environment=self.environment,
            deferrable=self.deferrable,
            poll_interval=self.poll_interval,
            *args,
            **kwargs,
        )

    def prepare_command(self):
        environment = dict(self.UV_EXPORT, **self.environment)
        commands_list = []
        commands_list.append(
            "\n".join([f"export {key}={value}" for key, value in environment.items()])
        )
        if self.base_dir is not None:
            commands_list.append(f"cd ~/{self.base_dir}")

        commands_list.append("source .venv/bin/activate")
        return commands_list

    def execute(self, context):
        commands_list = self.prepare_command()
        commands_list.append(self.command)
        self.command = "\n".join(commands_list)
        return super().execute(context)


class UvxGCEOperator(BaseSSHGCEOperator):
    """Run a CLI tool on a GCE instance via uvx (no repo clone or venv needed)."""

    template_fields = set(
        ["package", "python_version"] + list(BaseSSHGCEOperator.template_fields)
    )

    def __init__(
        self,
        instance_name: str,
        package: str,
        command: str,
        python_version: str = "3.13",
        environment: t.Dict[str, str] = {},
        *args,
        **kwargs,
    ):
        self.package = package
        self.python_version = python_version
        super().__init__(
            instance_name=instance_name,
            command=command,
            environment=environment,
            *args,
            **kwargs,
        )

    def execute(self, context):
        environment = dict(SSHGCEOperator.UV_EXPORT, **self.environment)
        commands_list = [
            "\n".join([f"export {key}={value}" for key, value in environment.items()]),
            f"command -v uv >/dev/null 2>&1 || curl -LsSf https://astral.sh/uv/{UV_VERSION}/install.sh | sh",
            f'uvx --python {self.python_version} --from "{self.package}" {self.command}',
        ]
        self.command = "\n".join(commands_list)
        return super().execute(context)


class InstallDependenciesOperator(SSHGCEOperator):
    REPO = "https://github.com/pass-culture/data-gcp.git"
    template_fields = set(
        [
            "branch",
            "instance_name",
            "base_dir",
            "python_version",
        ]
        + SSHGCEOperator.template_fields
    )

    def __init__(
        self,
        instance_name: str,
        branch: str = "master",  # Branch for repo
        environment: t.Dict[str, str] = {},
        python_version: str = "3.12",
        base_dir: str = "data-gcp",
        extras: t.Optional[t.List[str]] = None,
        *args,
        **kwargs,
    ):
        self.instance_name = instance_name
        self.environment = environment
        self.python_version = python_version
        self.branch = branch
        self.base_dir = base_dir
        # `uv sync` only installs [project.optional-dependencies] groups named
        # here (as `--extra <name>`) — omit to keep today's behavior (base deps
        # only) for every job that doesn't pass this.
        self.extras = extras
        # Call the parent class constructor but do not pass the command yet
        super(InstallDependenciesOperator, self).__init__(
            instance_name=self.instance_name,
            command="",  # Placeholder command
            environment=self.environment,
            base_dir=self.base_dir,  # Pass base_dir to parent class
            *args,
            **kwargs,
        )

    def execute(self, context):
        command = self.make_install_command(self.branch, self.base_dir, self.extras)

        self.command = command

        if LOCAL_ENV:
            # Locally, use gcloud compute ssh which natively handles SSH key
            # propagation and IAP tunnel auth via the developer's own gcloud
            # credentials. This first connection pushes SSH keys to the VM
            # metadata, allowing subsequent ComputeEngineSSHHook calls to work.
            commands_list = self.prepare_command()
            commands_list.append(self.command)
            self.command = "\n".join(commands_list)
            self.log.info(
                f"Local environment detected — using gcloud compute ssh "
                f"for instance {self.instance_name} in zone {self.gce_zone}"
            )
            return self._run_gcloud_ssh(context)

        return super(InstallDependenciesOperator, self).execute(context)

    def make_install_command(
        self,
        branch: str,
        base_dir: str = "data-gcp",
        extras: t.Optional[str | list[str]] = None,
    ) -> str:
        """
        Construct the command to clone the repo and install dependencies.
        """
        # Define the directory where the repo will be cloned
        REPO_DIR = "data-gcp"

        # Fail loudly and concisely: `set -eo pipefail` aborts on the first
        # failing command, and a single ERR trap prints one FATAL line naming
        # the exact command and exit code.
        clone_command = f"""
            cd ~/
            DIR={REPO_DIR}
            if [ -d "$DIR" ]; then
                echo "Directory exists. Fetching updates..."
                cd "$DIR"
                git fetch --all
                git reset --hard origin/{branch}
            else
                echo "Cloning repository..."
                git clone {self.REPO} "$DIR"
                cd "$DIR"
                git checkout {branch}
            fi
            cd ~/
        """

        if extras == "all":
            extras_flags = "--all-extras"
        elif extras:
            extras_flags = " ".join(f"--extra {shlex.quote(extra)}" for extra in extras)
        else:
            extras_flags = ""

        install_command = f"""
            curl -LsSf https://astral.sh/uv/{UV_VERSION}/install.sh | sh
            cd {base_dir}
            uv sync --python {self.python_version} {extras_flags}
        """

        deactivate_conda = (
            "echo 'conda config --set auto_activate_base false' >> ~/.bashrc"
        )

        return f"""
            set -eo pipefail
            trap 'echo "FATAL: install step failed (exit $?): $BASH_COMMAND" >&2' ERR
            {clone_command}
            {install_command}
            {deactivate_conda}
        """
