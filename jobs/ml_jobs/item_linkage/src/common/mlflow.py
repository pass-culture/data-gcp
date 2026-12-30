import datetime
import json
import os
from contextlib import contextmanager
from typing import Iterator

import gcsfs
import google.auth
import mlflow
from google.cloud import iam_credentials_v1

from src.constants import EXPERIMENT_NAME, MLFLOW_URI, SA_ACCOUNT

RUN_ID_FILENAME = "mlflow_run_id.txt"


def generate_jwt_payload(service_account_email: str, resource_url: str) -> str:
    """Generates JWT payload for service account.

    Creates a properly formatted JWT payload with standard claims (iss, sub,
    aud, iat, exp) needed for IAP authentication.
    Warning: the JWT token expires after 1 hour (3600 seconds)
    and needs to be regenerated after that.


    Args:
        service_account_email (str): Specifies the service account that the
        JWT is created for.
        resource_url (str): Specifies the scope of the JWT, the URL that the
        JWT will be allowed to access.

    Returns:
        str: JSON string containing the JWT payload with properly formatted
        claims.
    """
    # Create current time and expiration time (1 hour later) in UTC
    iat = datetime.datetime.now(tz=datetime.UTC)
    exp = iat + datetime.timedelta(seconds=3600)

    payload = {
        "iss": service_account_email,
        "sub": service_account_email,
        "aud": resource_url,
        "iat": int(iat.timestamp()),
        "exp": int(exp.timestamp()),
    }

    return json.dumps(payload)


def sign_jwt(target_sa: str, resource_url: str) -> str:
    """Signs JWT payload using ADC and IAM credentials API.

    Uses Google Cloud's IAM Credentials API to sign a JWT. This requires the
    caller to have iap.webServiceVersions.accessViaIap permission on the
    target service account.
    SA must have the role "Service Account Token Creator" on itself.

    Args:
        target_sa (str): Service Account JWT is being created for.
            iap.webServiceVersions.accessViaIap permission is required.
        resource_url (str): Audience of the JWT and scope of the JWT token.
            This is the URL of the IAP-secured application.

    Returns:
        str: A signed JWT that can be used to access IAP-secured applications.
            Use in Authorization header as: 'Bearer <signed_jwt>'
    """
    source_credentials, _ = google.auth.default()
    iam_client = iam_credentials_v1.IAMCredentialsClient(credentials=source_credentials)
    name = iam_client.service_account_path("-", target_sa)
    payload = generate_jwt_payload(target_sa, resource_url)
    response = iam_client.sign_jwt(name=name, payload=payload)

    return response.signed_jwt


def connect_remote_mlflow() -> None:
    """Connect to remote MLflow tracking server using signed JWT for authentication."""
    signed_jwt = sign_jwt(
        target_sa=SA_ACCOUNT,
        resource_url=MLFLOW_URI
        + "*",  # add * wildcard to get a token that works for all MLflow API endpoints
        # under the base URI
    )
    os.environ["MLFLOW_TRACKING_TOKEN"] = signed_jwt
    mlflow.set_tracking_uri(MLFLOW_URI)


def get_mlflow_experiment(experiment_name: str):
    experiment = mlflow.get_experiment_by_name(experiment_name)
    if experiment is None:
        mlflow.create_experiment(name=experiment_name)
        experiment = mlflow.get_experiment_by_name(experiment_name)
    return experiment


def run_id_path(run_path: str) -> str:
    """GCS file holding the MLflow run id of one DAG run, in its run folder.

    >>> run_id_path("gs://bucket/linkage_20261230T060000/")
    'gs://bucket/linkage_20261230T060000/mlflow_run_id.txt'
    """
    return f"{run_path.rstrip('/')}/{RUN_ID_FILENAME}"


def read_run_id(run_path: str) -> str | None:
    """MLflow run id of the DAG run whose folder is `run_path`, or None if start_run has not run yet."""
    fs = gcsfs.GCSFileSystem()
    path = run_id_path(run_path)
    if not fs.exists(path):
        return None
    with fs.open(path, "r") as file:
        return file.read().strip()


def write_run_id(run_path: str, run_id: str) -> None:
    with gcsfs.GCSFileSystem().open(run_id_path(run_path), "w") as file:
        file.write(run_id)


def start_run(
    *, run_path: str, run_name: str, tags: dict[str, str], params: dict[str, str]
) -> str:
    """Create the MLflow run of a DAG run, or resume it when the task is retried.

    The run id is kept in the run folder on GCS (`run_id_path`), so every step of this DAG run, on any VM,
    logs to this run, and another DAG run never does: its run folder is different.

    Args:
        run_path (str): The run folder, gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>.
        run_name (str): Name of the new run; kept as is on a retry.
        tags (dict[str, str]): Tags set on the run.
        params (dict[str, str]): Params logged on the run. A retry logs the same values, which MLflow accepts.

    Returns:
        str: The MLflow run id.
    """
    run_id = read_run_id(run_path)
    connect_remote_mlflow()
    experiment = get_mlflow_experiment(EXPERIMENT_NAME)
    with mlflow.start_run(
        experiment_id=experiment.experiment_id,
        run_id=run_id,
        run_name=None if run_id else run_name,
        tags=tags,
    ) as run:
        if run_id is None:
            write_run_id(run_path, run.info.run_id)
        mlflow.log_params(params)
    return run.info.run_id


@contextmanager
def resume_run(run_path: str) -> Iterator[mlflow.ActiveRun]:
    """Resume the MLflow run of the DAG run whose folder is `run_path`.

    Raises:
        RuntimeError: start_run has not run for this run folder.
    """
    run_id = read_run_id(run_path)
    if run_id is None:
        raise RuntimeError(
            f"No MLflow run for {run_path}: the DAG's start_mlflow_run task creates it "
            "(main.py start_run)."
        )
    connect_remote_mlflow()
    with mlflow.start_run(run_id=run_id) as run:
        yield run


def log_metrics_to_run(run_path: str, metrics: dict[str, float]) -> None:
    """Log metrics to the MLflow run of the DAG run whose folder is `run_path`.

    Counts are metrics, not params: a metric can be plotted across runs, and logging it again (a retry) adds a
    value instead of failing like a changed param does.
    """
    with resume_run(run_path):
        mlflow.log_metrics({name: float(value) for name, value in metrics.items()})
