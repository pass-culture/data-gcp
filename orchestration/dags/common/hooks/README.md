# Hooks

A hook is the code that talks to an outside system: the Compute Engine API, a VM over SSH, Slack, BigQuery, elementary.
It does not decide when to run. Operators (`../operators/`) and triggers (`../triggers/`) call it.

## Files

| File | What it holds | Used by |
|---|---|---|
| `gce.py` | Compute Engine VMs and the jobs run on them over SSH (see below) | `operators/gce.py`, `triggers/gce.py`, DAG `on_failure_callback` |
| `image.py` | VM boot images: `CPUImage` (Ubuntu 22.04) and `TFGPUImage` (Deep Learning image with CUDA), each with its startup script and the time to wait for it after boot. `MACHINE_TYPE` maps `"cpu"` / `"gpu"` to them | `GCEHook`, `StartGCEOperator` |
| `startup_scripts/` | Jinja templates of the VM startup scripts, rendered by `image.py` | `image.py`, see [`startup_scripts/README.md`](startup_scripts/README.md) |
| `network.py` | VPC networks and subnetworks of the VMs, per environment. `BASE_NETWORK_LIST` by default; `GKE_NETWORK_LIST` also reaches ClickHouse (outside prod) | `GCEHook`, `StartGCEOperator(use_gke_network=...)` |
| `slack.py` | `SlackHook.send_message`: posts a text or blocks to a Slack webhook. `SlackTeam` holds the Slack group ids of DS and DE, to ping them | `operators/slack.py`, alert callbacks |
| `monitoring.py` | `ElementaryReport`: builds the elementary (dbt monitoring) report and uploads it to GCS, or sends the dbt alerts to Slack | `operators/monitoring.py` |
| `airflow_metrics.py` | `collect_airflow_metrics`: reads the Airflow metadata database (last run and task states of each active scheduled DAG) and writes one row per DAG to a BigQuery partition | the `airflow_dag_metrics` DAG |

## `gce.py`

### `GCEHook`: the VMs

Wraps the Compute Engine API. Use it as a context manager (`with GCEHook(...) as hook:`).

- `start_vm`: creates the VM, or does nothing if it already runs. Sets machine type, GPU, disk, networks,
  service account, startup script, labels (`DEFAULT_LABELS` plus yours, made valid for GCE),
  and the provisioning model: `STANDARD`, preemptible, or `FLEX_START` (GPU capacity queued by DWS).
  Waits until the VM is `RUNNING`, except for a deferrable `FLEX_START` request (see `GCEInstanceRunningTrigger`).
- `get_instance`, `list_instances`, `stop_vm`, `delete_vm`.
- `delete_instances(job_type, timeout_in_minutes)`: deletes the Airflow VMs of this environment and `job_type`
  that are older than the timeout, except those labelled `keep_alive=true`. Used by `CleanGCEOperator`.
- `clear_ssh_keys`: removes the stale SSH keys that each SSH connection adds to the VM metadata.

`on_failure_callback_stop_vm` stops the VM of a failed task when its `job_type` label is in
`STOP_UPON_FAILURE_LABELS` (`long_ml`), so it no longer costs money but its disk is kept.

### `SSHGCEJobManager`: a command, waited for

Runs one shell command on the VM over SSH (IAP tunnel) and waits for it to end.
Pushes the exit code (`ssh_exit`) and the last line of the output (`result`) to XCom, retries when SSH fails to connect,
and removes the SSH key of the session afterwards. Used by `SSHGCEOperator` when `deferrable=False`.

### `DeferrableSSHGCEJobManager`: a command, run in the background

For `deferrable=True`. It wraps the command in a script that starts it in the background on the VM,
prints the job id and returns at once, so the Airflow worker is freed. The job writes its state to
`~/airflow_jobs/<job_id>/` on the VM: `status` (`running`, then `completed`, `failed` or `interrupted`), `pid`
and `output` (stdout and stderr).

With a `status_uri` (the default "gcs" monitor), the VM also publishes the job state to GCS itself, with `gsutil`:

| Object under `status_uri` | Content | When |
|---|---|---|
| `status` | `running`, then the final status | at start, then at the end |
| `heartbeat` | UTC time | every `heartbeat_interval` (60 s) |
| `output_tail.log` | last 1000 lines of the output | with each heartbeat, and at the end |
| `output.log` | full output | at the end, before the final status (up to 5 tries) |

`status_uri` is built by `vm_job_status_uri`, one folder per task attempt, laid out like Airflow task logs:
`<VM_JOBS_BASE_URI>/dag_id=<dag>/run_id=<run>/task_id=<task>/[map_index=<i>/]attempt=<n>`.
`VM_JOBS_BASE_URI` is the `vm_jobs/` folder of the Airflow remote logs bucket (`common/config.py`).

Without `status_uri` (the "ssh" monitor), the triggerer reads the state over SSH, with
`run_ssh_status_check_command`, and `run_ssh_cleanup_command` archives the output to
`~/airflow_jobs/archive/<job_id>_output.log` and removes the job folder.

The full flow, from operator to trigger and back, is in [`../triggers/README.md`](../triggers/README.md).
