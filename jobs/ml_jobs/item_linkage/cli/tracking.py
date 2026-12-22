import json

import mlflow
import typer
from loguru import logger

from src.common.mlflow import start_linkage_run
from src.tracking.run_context import (
    build_run_name,
    build_run_params,
    build_run_tags,
    get_git_sha,
)

app = typer.Typer()


@app.command()
def start_run(
    params: str = typer.Option(default="{}", help="DAG run params, as JSON"),
    dag_run_id: str = typer.Option(default="", help="Airflow DAG run id"),
) -> None:
    """
    Start the MLflow run of a linkage DAG run and log its settings.

    Run first on the VM: the following steps resume this run.
    The run id is printed as the last line of stdout: the DAG reads it from the
    task's XCom (`result`) and stores it with the run metrics in BigQuery.
    """
    dag_params = json.loads(params)
    run_params = build_run_params(dag_params, dag_run_id)
    tags = build_run_tags(dag_params, dag_run_id, get_git_sha())
    logger.info(f"Linkage run params: {run_params}, tags: {tags}")
    with start_linkage_run(
        new_run=True,
        run_name=build_run_name(dag_params, dag_run_id),
        tags=tags,
    ) as run:
        mlflow.log_params(run_params)
        logger.info(f"MLflow run: {run.info.run_id}")
    print(run.info.run_id)
