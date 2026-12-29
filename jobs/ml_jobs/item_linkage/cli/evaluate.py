import typer

from src.evaluation.evaluate import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to evaluate"),
    input_candidates_path: str = typer.Option(
        default=..., help="Path to linkage candidates"
    ),
    linkage_path: str = typer.Option(default=..., help="Path to linkage output"),
) -> None:
    run(
        linkage_type=linkage_type,
        input_candidates_path=input_candidates_path,
        linkage_path=linkage_path,
    )


if __name__ == "__main__":
    app()
