"""Options shared by the workflow steps: --workflow and --run-path."""

import typer

from src.config import WorkflowConfig, load_workflow_config, workflow_names
from src.workflows.paths import WorkflowPaths

WORKFLOW_OPTION = typer.Option(
    default=...,
    help=f"Workflow to run: a config in configs/workflows/ ({', '.join(workflow_names())})",
)
RUN_PATH_OPTION = typer.Option(
    default=...,
    help="GCS folder of the run: gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>",
)


def load(workflow: str, run_path: str) -> tuple[WorkflowConfig, WorkflowPaths]:
    """Load and validate the workflow config before any data is read."""
    return load_workflow_config(workflow), WorkflowPaths(
        run_path=run_path, workflow=workflow
    )
