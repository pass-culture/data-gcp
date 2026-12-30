import typer

from cli.workflow import RUN_PATH_OPTION, WORKFLOW_OPTION, load
from src.workflows.assign_ids import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    workflow: str = WORKFLOW_OPTION,
    run_path: str = RUN_PATH_OPTION,
    recompute_product_ties: bool = typer.Option(
        default=False,
        help="On a product tie, ignore the previous item_id and keep the oldest "
        "product (identity.id_from target only)",
    ),
) -> None:
    config, paths = load(workflow, run_path)
    run(config=config, paths=paths, recompute_product_ties=recompute_product_ties)


if __name__ == "__main__":
    app()
