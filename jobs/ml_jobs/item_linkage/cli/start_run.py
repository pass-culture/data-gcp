"""start_run command: create the MLflow run of a DAG run, before any step logs to it."""

import json
import subprocess

import typer
from loguru import logger

from src.common.mlflow import start_run
from src.constants import ENV_SHORT_NAME

app = typer.Typer()


def get_git_sha() -> str:
    """Commit of the code running on the VM, or `unknown` outside a git checkout."""
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def build_run_params(dag_params: dict) -> dict[str, str]:
    """MLflow params of a DAG run: its DAG params, prefixed `dag_`. Lists and dicts are JSON-encoded.

    >>> build_run_params({"preserved_link_methods": ["product_linkage"], "batch_size": 100000})
    {'dag_preserved_link_methods': '["product_linkage"]', 'dag_batch_size': '100000'}
    """
    return {
        f"dag_{name}": json.dumps(value)
        if isinstance(value, list | dict)
        else str(value)
        for name, value in dag_params.items()
    }


def build_run_tags(dag_params: dict, dag_run_id: str, git_sha: str) -> dict[str, str]:
    """MLflow tags of a DAG run, to filter runs in the UI.

    >>> build_run_tags({"branch": "master"}, "scheduled__2026-12-23", "abc")["branch"]
    'master'
    """
    return {
        "env": ENV_SHORT_NAME,
        "dag_run_id": dag_run_id,
        "branch": str(dag_params.get("branch", "unknown")),
        "git_sha": git_sha,
    }


@app.command(
    help="Create the MLflow run of a DAG run, or resume it when the task is retried, "
    "and log the DAG params and tags (env, DAG run id, branch, commit). Its id is "
    "kept in <run-path>/mlflow_run_id.txt: every step of this DAG run logs to it."
)
def main(
    run_path: str = typer.Option(
        ..., help="Run folder, gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>"
    ),
    run_name: str = typer.Option(..., help="MLflow run name, e.g. run_<run date>"),
    dag_run_id: str = typer.Option(default="", help="Airflow DAG run id"),
    params: str = typer.Option(default="{}", help="DAG run params, as JSON"),
) -> None:
    dag_params = json.loads(params)
    run_id = start_run(
        run_path=run_path,
        run_name=run_name,
        tags=build_run_tags(dag_params, dag_run_id, get_git_sha()),
        params=build_run_params(dag_params),
    )
    logger.info(f"MLflow run {run_id} for {run_path}")


if __name__ == "__main__":
    app()
