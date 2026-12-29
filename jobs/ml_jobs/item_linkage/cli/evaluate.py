import typer

from src.evaluation.evaluate import run

app = typer.Typer()


@app.command()
def main(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to evaluate"),
    input_candidates_path: str = typer.Option(
        default=..., help="Path to linkage candidates"
    ),
    linkage_path: str = typer.Option(default=..., help="Path to linkage output"),
) -> None:
    """
    Evaluation of linkage results.

    This function:
      1) Reads the candidates from the specified path.
      2) Reads the final linkage output from another path.
      3) Renames columns as needed for consistency.
      4) Delegates to an evaluation function for further analysis.

    Args:
        linkage_type (str): The type of linkage to evaluate.
        input_candidates_path (str): The GCS path where linkage candidates are found.
        linkage_path (str): The GCS path where the final linkage output is found.
    """
    run(
        linkage_type=linkage_type,
        input_candidates_path=input_candidates_path,
        linkage_path=linkage_path,
    )


if __name__ == "__main__":
    app()
