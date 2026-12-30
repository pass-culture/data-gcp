# Triggers

A trigger is what a deferrable operator waits on. The operator starts the work, then calls `self.defer(trigger=...)`:
its task leaves the Airflow worker, and the trigger runs in the **triggerer**, a separate Airflow process that runs
many triggers at once in one asyncio event loop. When the work ends, the trigger yields a `TriggerEvent`, and Airflow
resumes the task on a worker in the operator's `execute_complete(event)`.

So a long job does not hold a worker slot while it runs. In exchange, a trigger must be cheap and never block the event
loop: blocking calls (SSH, Compute API, GCS) run in thread pools. A trigger is also rebuilt from `serialize()` when the
triggerer restarts, so all its state must be in the serialized arguments (hence absolute deadlines, not durations).

The hooks the triggers call are described in [`../hooks/README.md`](../hooks/README.md), the operators that defer to
them in [`../operators/README.md`](../operators/README.md).

## Files

`gce.py` holds the three triggers of the GCE operators.

| Trigger | Waits for | Deferred by |
|---|---|---|
| `GCEInstanceRunningTrigger` | a `FLEX_START` VM to reach `RUNNING` | `StartGCEOperator` |
| `DeferrableGCSJobMonitorTrigger` | a VM job to end, reading its state from GCS ("gcs" monitor, default) | `SSHGCEOperator` and subclasses, `deferrable=True` |
| `DeferrableSSHJobMonitorTrigger` | a VM job to end, reading its state over SSH ("ssh" monitor) | same, with `deferrable_monitor="ssh"` or without `VM_JOBS_BASE_URI` |

### `GCEInstanceRunningTrigger`

A `FLEX_START` request can wait in `PENDING` for GPU capacity for up to 2 hours. Every `poll_interval` seconds, the
trigger asks the Compute API for the VM status. It ends with `running_ok` when the VM runs, and with an error when the
VM is gone (request expired), reaches a terminal state, the API refuses access (401/403), or the deadline passes.

### `DeferrableGCSJobMonitorTrigger`

The VM publishes the job state to GCS itself (see `DeferrableSSHGCEJobManager` in the hooks), so this trigger needs no
SSH: it only reads small objects, with a GCS client authenticated as the triggerer's service account
(`service_account_client`). Every `poll_interval` seconds it reads `<status_uri>/status`:

- a final status (`completed`, `failed`, `interrupted`): ends, with the last lines of `output_tail.log`;
- `running` with a `heartbeat` older than `stale_after` (15 min): asks the Compute API whether the VM still runs.
  Error if it does not, or if the heartbeat is older than `stale_limit` (1 h);
- no `status` object after `not_found_retries` polls: error.

### `DeferrableSSHJobMonitorTrigger`

The older monitor. Every `poll_interval` seconds, it connects to the VM over SSH (IAP tunnel), reads
`~/airflow_jobs/<job_id>/status` and the last 1000 lines of `output`, and checks that the process still runs. When the
job ends, it archives the output on the VM, removes the job folder and yields the event. Each check starts a gcloud
tunnel process in the triggerer, so at most `TRIGGERER_MAX_CONCURRENT_SSH` (2) run at once.

## A deferrable VM job, end to end

```
worker      SSHGCEOperator.execute
              └─ SSH: start the job in the background on the VM, get its job id
              └─ defer(DeferrableGCSJobMonitorTrigger)              → worker slot freed
VM          job runs, writes ~/airflow_jobs/<job_id>/{status,pid,output}
              └─ gsutil: status, heartbeat, output_tail.log         → gs://<logs bucket>/vm_jobs/.../attempt=<n>/
              └─ at the end: output.log, output_tail.log, then the final status
triggerer   reads status (and heartbeat) every poll_interval
              └─ final status → TriggerEvent(status, logs = tail of output_tail.log)
worker      SSHGCEOperator.execute_complete
              └─ prints the full output.log in the task log
              └─ task succeeds, or fails with the log tail
```
