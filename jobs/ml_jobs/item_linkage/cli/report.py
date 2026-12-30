"""report command: the run's observability report, once per DAG run after the last workflow."""

import datetime

import typer

from cli.workflow import RUN_PATH_OPTION
from src.config import load_workflow_config
from src.workflows.report import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    run_path: str = RUN_PATH_OPTION,
    workflow: list[str] = typer.Option(
        ...,
        help="A workflow of the run, repeated in LINKAGE_WORKFLOWS order (--workflow product --workflow ...)",
    ),
    run_date: datetime.datetime = typer.Option(
        ..., formats=["%Y-%m-%d"], help="Run date, as build_mapping.sql sets linked_at"
    ),
) -> None:
    for name in workflow:
        load_workflow_config(name)
    run(run_path=run_path, workflows=workflow, run_date=run_date.date())


if __name__ == "__main__":
    app()
