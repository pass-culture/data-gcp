# Operators

An operator is one kind of task in a DAG: its `execute(context)` method is what runs when the task runs.
The operators here are the ones shared by the DAGs of this repo. They call hooks (`../hooks/`) to reach outside
systems and, when deferrable, hand the waiting to a trigger (`../triggers/`).

See [`../hooks/README.md`](../hooks/README.md) and [`../triggers/README.md`](../triggers/README.md).

## Files

| File | Operators | What they do |
|---|---|---|
| `gce.py` | `StartGCEOperator`, `InstallDependenciesOperator`, `SSHGCEOperator`, `UvxGCEOperator`, `StopGCEOperator`, `DeleteGCEOperator`, `CleanGCEOperator` | Run a job on a Compute Engine VM (see below) |
| `kubernetes.py` | `CustomKubernetesPodOperator` | Run a job in a Kubernetes pod, the replacement of the GCE operators (see below) |
| `bigquery.py` | `bigquery_job_task`, `bigquery_view_task`, `bigquery_federated_query_task` | Functions that build a BigQuery operator from a SQL file: write a query result to a table, create a view, or copy the result of a query on the applicative Cloud SQL database (`EXTERNAL_QUERY`) |
| `monitoring.py` | `GenerateElementaryReportOperator`, `SendElementaryMonitoringReportOperator` | Build the elementary (dbt monitoring) report, send the dbt alerts to Slack |
| `slack.py` | `SendSlackMessageOperator` | Post a text or blocks to a Slack webhook |
| `sensor.py` | `TimeSleepSensor` | For scheduled runs, wait until `execution_delay + sleep_duration` after the run's logical date; manual runs pass at once |

## `gce.py`: a job on a VM

A VM DAG usually chains:

```
StartGCEOperator → InstallDependenciesOperator → SSHGCEOperator (one or more) → DeleteGCEOperator
```

| Operator | What it does |
|---|---|
| `StartGCEOperator` | Creates the VM `<GCE_BASE_PREFIX>-<instance_name>`: machine type, GPU, disk, labels, zone, provisioning model (`STANDARD`, preemptible or `FLEX_START`). A `FLEX_START` request is deferrable by default: it waits for GPU capacity in `GCEInstanceRunningTrigger` |
| `InstallDependenciesOperator` | Clones or updates `data-gcp` at `branch` on the VM, installs uv and the job's dependencies (`uv sync`, with `extras`) |
| `SSHGCEOperator` | Runs `command` on the VM in the job folder (`base_dir`), with its `.venv` activated and `environment` exported |
| `UvxGCEOperator` | Runs a published CLI tool with `uvx`, without cloning the repo |
| `StopGCEOperator` | Stops the VM (its disk is kept) |
| `DeleteGCEOperator` | Deletes the VM, in the zone it was created in. High priority, so VMs do not wait to be deleted |
| `CleanGCEOperator` | Deletes the old Airflow VMs of a `job_type` that are older than `timeout_in_minutes`, except those labelled `keep_alive=true` |

`SSHGCEOperator`, `UvxGCEOperator` and `InstallDependenciesOperator` share `BaseSSHGCEOperator`:

- `deferrable=False` (default): the worker stays connected over SSH until the command ends.
- `deferrable=True`: the command starts in the background on the VM and the task defers. The worker slot is freed
  while the job runs. `deferrable_monitor` chooses how the triggerer follows the job:
  - `"gcs"` (default when the Airflow remote logs bucket is set): the VM publishes `status`, `heartbeat`,
    `output_tail.log` and `output.log` under `<remote logs bucket>/vm_jobs/dag_id=.../attempt=<n>/`.
    The task log gives a console link to `output_tail.log` to read the live output, and prints the full `output.log`
    when the job ends.
  - `"ssh"`: the triggerer reads the job state over SSH.

The full flow is in [`../triggers/README.md`](../triggers/README.md#a-deferrable-vm-job-end-to-end).

## `kubernetes.py`: a job in a pod

`CustomKubernetesPodOperator` wraps `KubernetesPodOperator` with two settings:

- `runtime_mode`
  - `"gitsynced"`: the pod clones the repo at `runtime_branch` (only `microservice_path` and `runtime_sparse_paths`)
    and runs `uv run <arguments>` in it, on the base Python image or `runtime_image`.
  - `"containerized"`: the pod runs a prebuilt `runtime_image`.
- `orchestration_mode`
  - `"celery"` (default): the task runs on a Celery worker.
  - `"kubernetes"`: the task runs on the `kubernetes` queue, in a worker pod that clones the DAGs at `dag_branch`.
    `dag_branch` and `dag_image_tag` must be literal strings, not templates.

It also sets the image registry, the security context, the default environment variables (`GCP_PROJECT_ID`,
`ENV_SHORT_NAME`, `RUN_ID`, ...) and the resources. To move a DAG from the GCE operators to pods, use the
`gce-to-gke-migration` skill.
