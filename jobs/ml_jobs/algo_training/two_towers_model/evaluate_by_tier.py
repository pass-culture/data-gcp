# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = [
#     "gcsfs>=2023.5.0",
#     "google-auth",
#     "google-cloud-iam>=2.22.0",
#     "loguru>=0.6.0",
#     "mlflow>=3.10.1",
#     "numpy>=1.26.4",
#     "pandas>=2.2.0",
#     "pyarrow>=23.0.1",
#     "recommenders>=1.2.1",
#     "scipy",
#     "tensorflow[and-cuda]>=2.16.0; sys_platform == 'linux'",
#     "tensorflow>=2.16.0; sys_platform != 'linux'",
#     "tensorflow-recommenders>=0.7.3",
#     "tf-keras>=2.18.0",
#     "tqdm>=4.64.1",
#     "typer>=0.7.0",
# ]
#
# [tool.uv]
# # tensorflow-recommenders pulls tensorflow-macos on darwin, which has no wheel for
# # Python 3.12; drop it, `tensorflow` itself is declared above for non-linux platforms.
# override-dependencies = ["tensorflow-macos; sys_platform == 'never'"]
# ///
# Run from jobs/ml_jobs/algo_training (`gsutil` and gcloud credentials required):
#   ENV_SHORT_NAME=prod uv run two_towers_model/evaluate_by_tier.py \
#     --experiment-name algo_training_two_towers_v1.2_prod \
#     --storage-path gs://data-bucket-ml-temp-prod/algo_training_prod/<dag folder>

import os
import sys
from pathlib import Path

# Local packages (`commons`, `two_towers_model`) are not installed: make the script
# runnable without PYTHONPATH by adding jobs/ml_jobs/algo_training to the import path.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import json
import subprocess
from datetime import datetime
from typing import Optional

import mlflow
import tensorflow as tf
import typer
from loguru import logger

from commons.constants import (
    ENV_SHORT_NAME,
    MLFLOW_RUN_ID_FILENAME,
    MODEL_DIR,
    STORAGE_PATH,
)
from commons.data_collect_queries import read_from_gcs
from commons.mlflow_tools import connect_remote_mlflow
from two_towers_model.utils.evaluate import (
    generate_predictions,
    load_data_for_evaluation,
)
from two_towers_model.utils.tier_evaluation import evaluate_by_tier


def _fail(message: str) -> None:
    logger.error(message)
    raise typer.Exit(code=1)


def _check_env(experiment_name: str) -> None:
    """commons.constants picks the MLflow server and service account from ENV_SHORT_NAME."""
    suffix = experiment_name.rsplit("_", 1)[-1]
    if suffix in {"prod", "stg", "dev"} and suffix != ENV_SHORT_NAME:
        _fail(
            f"Experiment '{experiment_name}' belongs to '{suffix}' but ENV_SHORT_NAME="
            f"'{ENV_SHORT_NAME}'. Re-run with ENV_SHORT_NAME={suffix}."
        )


def _resolve_run_id(experiment_id: str, run_id: Optional[str]) -> str:
    """Explicit --run-id, else the file written by train.py on the VM, else the latest
    finished run of the experiment."""
    if run_id:
        return run_id
    run_id_file = Path(MODEL_DIR or ".") / f"{MLFLOW_RUN_ID_FILENAME}.txt"
    if MODEL_DIR and run_id_file.exists():
        return run_id_file.read_text().strip()
    runs = mlflow.search_runs(
        experiment_ids=[experiment_id],
        filter_string="attributes.status = 'FINISHED'",
        order_by=["attributes.start_time DESC"],
        max_results=1,
    )
    if runs.empty:
        _fail("No finished run found in this experiment; pass --run-id.")
    latest = runs.iloc[0]
    logger.warning(
        f"No --run-id given: using the latest finished run {latest['run_id']} "
        f"(started {latest['start_time']}). Make sure --storage-path is the data of this run."
    )
    return latest["run_id"]


def _resolve_storage_path(storage_path: Optional[str]) -> str:
    """Train/test data must be the ones of the evaluated run: never guessed silently."""
    storage_path = storage_path or STORAGE_PATH
    if storage_path:
        return storage_path.rstrip("/")
    root = f"gs://data-bucket-ml-temp-{ENV_SHORT_NAME}/algo_training_{ENV_SHORT_NAME}/"
    listing = subprocess.run(
        ["gsutil", "ls", root],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    folders = sorted(
        f.rstrip("/") for f in listing.stdout.splitlines() if "two_towers" in f
    )[-5:]
    hint = "\n".join(f"  {f}" for f in folders) or f"  (nothing listed under {root})"
    _fail(
        "Missing --storage-path (folder holding recommendation_training_data / "
        "recommendation_test_data of the evaluated run, the DAG's STORAGE_PATH).\n"
        f"Latest candidates:\n{hint}"
    )


def main(
    experiment_name: str = typer.Option(..., help="Name of the experiment on MLflow"),
    storage_path: Optional[str] = typer.Option(
        None,
        help="GCS folder of the run's datasets (default: STORAGE_PATH env var)",
    ),
    run_id: Optional[str] = typer.Option(
        None,
        help="MLflow run to evaluate (default: MODEL_DIR/mlflow_run_id.txt, else latest finished run)",
    ),
    train_dataset_name: str = typer.Option(
        "recommendation_training_data", help="Name of the training dataset in storage"
    ),
    test_dataset_name: str = typer.Option(
        "recommendation_test_data", help="Name of the test dataset in storage"
    ),
    k_list: str = typer.Option(
        "50,150,250",
        help="Comma-separated cut-offs (150 = size of one prod retrieval call)",
    ),
    n_boot: int = typer.Option(200, help="Bootstrap resamples for the 95 % CI"),
    output_path: Optional[str] = typer.Option(
        None,
        help="Where to write the JSON report (default: MODEL_DIR/tier_metrics.json, or ./)",
    ),
    log_to_mlflow: bool = typer.Option(
        True, help="Attach the report to the MLflow run"
    ),
    model_uri: Optional[str] = typer.Option(
        None,
        help="Load the SavedModel from this path (gs:// or local) instead of MLflow. "
        "Skips every MLflow call (no service-account token needed); the report is not logged.",
    ),
):
    """Recall@k per (user tier x item tier) for the two-tower model vs popularity and random.

    Output: a JSON report that the Reco Explorer page (docs/audit/reco_explorer) can load.
    """
    _check_env(experiment_name)
    ks = [int(k) for k in k_list.split(",") if k.strip()]
    output_path = output_path or str(Path(MODEL_DIR or ".") / "tier_metrics.json")
    storage_path = _resolve_storage_path(storage_path)

    if model_uri:
        # No MLflow access: the caller is responsible for pairing model and data.
        experiment_id, log_to_mlflow = None, False
        run_id = run_id or "unknown (loaded from --model-uri)"
        artifact_uri = model_uri.rstrip("/")
        logger.info(f"Evaluating {artifact_uri} on {storage_path} (MLflow skipped)")
    else:
        connect_remote_mlflow()
        experiment = mlflow.get_experiment_by_name(experiment_name)
        if experiment is None:
            _fail(f"Experiment '{experiment_name}' not found on the MLflow server.")
        experiment_id = experiment.experiment_id
        run_id = _resolve_run_id(experiment_id, run_id)
        logger.info(f"Evaluating run {run_id} on {storage_path}")
        with mlflow.start_run(experiment_id=experiment_id, run_id=run_id):
            artifact_uri = mlflow.get_artifact_uri("model")
    model = tf.keras.models.load_model(artifact_uri, compile=False)

    data = load_data_for_evaluation(
        storage_path=storage_path,
        train_dataset_name=train_dataset_name,
        test_dataset_name=test_dataset_name,
    )
    # One row per interaction (duplicates kept): defines popularity counts and tiers
    train_interactions = read_from_gcs(
        storage_path, train_dataset_name, parallel=False
    )[["user_id", "item_id"]].astype({"user_id": str, "item_id": str})

    logger.info("Inferring model predictions")
    predictions = generate_predictions(
        model=model, train_data=data["train"], test_data=data["test"], max_k=max(ks)
    )

    logger.info("Computing tier report")
    report = evaluate_by_tier(
        test=data["test"],
        train_interactions=train_interactions,
        predictions=predictions,
        k_list=ks,
        n_boot=n_boot,
        meta={
            "generated_at": datetime.now().isoformat(),
            "experiment_name": experiment_name,
            "run_id": run_id,
            "model_uri": artifact_uri,
            "storage_path": storage_path,
            "train_dataset_name": train_dataset_name,
            "test_dataset_name": test_dataset_name,
        },
    )

    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(report, f, indent=2)
    logger.info(f"Tier report written to {output_path}")

    if log_to_mlflow:
        connect_remote_mlflow()
        with mlflow.start_run(experiment_id=experiment_id, run_id=run_id, nested=True):
            mlflow.log_artifact(output_path, "tier_evaluation")


if __name__ == "__main__":
    typer.run(main)
