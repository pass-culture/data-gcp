import typer

from cli.workflow import RUN_PATH_OPTION, WORKFLOW_OPTION, load
from src.workflows.evaluate import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    workflow: str = WORKFLOW_OPTION,
    run_path: str = RUN_PATH_OPTION,
) -> None:
    config, paths = load(workflow, run_path)
    run(config=config, paths=paths)


if __name__ == "__main__":
    app()
