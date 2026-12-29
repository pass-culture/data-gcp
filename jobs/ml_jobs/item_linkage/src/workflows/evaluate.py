"""evaluate step: coverage and duplicate plots of one workflow's links, logged to MLflow."""

import mlflow
from loguru import logger

from src.common.io import read_parquet_files_from_gcs_directory
from src.common.mlflow import connect_remote_mlflow, get_mlflow_experiment
from src.config import WorkflowConfig
from src.constants import (
    EVALUATION_FEATURES,
    EXPERIMENT_NAME,
    MLFLOW_RUN_ID_FILENAME,
    RUN_NAME,
)
from src.evaluation.evaluate import (
    build_evaluation_paths,
    evaluate_matching,
    evaluate_matching_by_subcategory,
)
from src.workflows.paths import WorkflowPaths


def run(*, config: WorkflowConfig, paths: WorkflowPaths) -> None:
    """
    Evaluation of linkage results.

    This function:
      1) Reads the workflow's candidates.
      2) Reads the linked offers with their item_id (<run>/<workflow>/assigned).
      3) Renames columns as needed for consistency.
      4) Delegates to an evaluation function for further analysis, and logs the plots to MLflow.

    Args:
        config (WorkflowConfig): The workflow config (configs/workflows/<workflow>.yaml).
        paths (WorkflowPaths): The GCS layout of the run.
    """
    candidates_clean = read_parquet_files_from_gcs_directory(
        paths.candidates, columns=EVALUATION_FEATURES
    )
    candidates_clean = candidates_clean.rename(
        columns={
            "item_id": "item_id_candidate",
            "offer_subcategory_id": "offer_subcategory_id_candidate",
        }
    )

    linkage = read_parquet_files_from_gcs_directory(paths.assigned)
    logger.info(f"linkage: {linkage.columns}")
    logger.info(f"candidates_clean: {candidates_clean.columns}")
    plot_paths = build_evaluation_paths(config.name)
    logger.info(f"paths: {plot_paths}")
    evaluate_matching(
        candidates_clean,
        linkage,
        output_file=plot_paths["evaluation_plots"],
    )
    evaluate_matching_by_subcategory(
        candidates_clean,
        linkage,
        output_file=plot_paths["subcategory_evaluation_plots"],
    )

    connect_remote_mlflow()
    experiment = get_mlflow_experiment(EXPERIMENT_NAME)
    with open(f"{MLFLOW_RUN_ID_FILENAME}.txt", mode="r") as file:
        run_id = file.read()
    with mlflow.start_run(
        experiment_id=experiment.experiment_id, run_id=run_id, run_name=RUN_NAME
    ):
        mlflow.log_artifact(
            "plots",
            artifact_path="",
        )
