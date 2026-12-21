import json

import mlflow
import typer
from loguru import logger

from constants import (
    ENV_SHORT_NAME,
    MATCHES_REQUIRED,
    MATCHING_FEATURES,
    N_PROBES,
    NUM_PARTITIONS,
    NUM_SUB_VECTORS,
    REFINE_FACTOR,
    SEMANTIC_RETRIEVAL_UPPER_BOUND,
)
from utils.mlflow_tools import start_linkage_run

app = typer.Typer()


def build_run_params(dag_params: dict, dag_run_id: str) -> dict[str, str]:
    """
    MLflow params of one linkage run: the DAG params and the matching settings.

    Args:
        dag_params (dict): The DAG run params (`{{ params }}`).
        dag_run_id (str): The Airflow DAG run id (`{{ run_id }}`).

    Returns:
        dict[str, str]: Param name -> value. Lists and dicts are JSON-encoded, so
        `["product_linkage"]` stays readable and comparable across runs.
    """
    params = {
        f"dag_{name}": json.dumps(value) if isinstance(value, (list, dict)) else value
        for name, value in dag_params.items()
    }
    params.update(
        {
            "dag_run_id": dag_run_id,
            "env": ENV_SHORT_NAME,
            "retrieval_distance_upper_bound": SEMANTIC_RETRIEVAL_UPPER_BOUND,
            "retrieval_n_probes": N_PROBES,
            "retrieval_refine_factor": REFINE_FACTOR,
            "index_num_partitions": NUM_PARTITIONS,
            "index_num_sub_vectors": NUM_SUB_VECTORS,
            "matches_required": MATCHES_REQUIRED,
        }
    )
    for linkage_type, features in MATCHING_FEATURES.items():
        for feature, settings in features.items():
            params[f"{linkage_type}_{feature}_method"] = settings["method"]
            params[f"{linkage_type}_{feature}_threshold"] = settings["threshold"]
    return {name: str(value) for name, value in params.items()}


@app.command()
def main(
    params: str = typer.Option(default="{}", help="DAG run params, as JSON"),
    dag_run_id: str = typer.Option(default="", help="Airflow DAG run id"),
) -> None:
    """
    Start the MLflow run of a linkage DAG run and log its settings.

    Run first on the VM: the following steps resume this run.
    """
    run_params = build_run_params(json.loads(params), dag_run_id)
    logger.info(f"Linkage run params: {run_params}")
    with start_linkage_run(new_run=True) as run:
        mlflow.log_params(run_params)
        logger.info(f"MLflow run: {run.info.run_id}")


if __name__ == "__main__":
    app()
