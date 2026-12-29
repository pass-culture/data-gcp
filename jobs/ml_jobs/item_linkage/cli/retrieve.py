"""Retrieval command: builds the LanceDB index of the workflow's targets, then runs the ANN search of each candidate."""

import typer

from cli.workflow import RUN_PATH_OPTION, WORKFLOW_OPTION, load
from src.constants import PARQUET_BATCH_SIZE
from src.workflows.retrieve import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    workflow: str = WORKFLOW_OPTION,
    run_path: str = RUN_PATH_OPTION,
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet files",
    ),
) -> None:
    config, paths = load(workflow, run_path)
    run(config=config, paths=paths, batch_size=batch_size)


if __name__ == "__main__":
    app()
