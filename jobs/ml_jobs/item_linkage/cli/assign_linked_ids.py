import typer

from src.clustering.graph import run

app = typer.Typer()


@app.command()
def main(
    input_path: str = typer.Option(default=..., help="GCS parquet path"),
    output_path: str = typer.Option(default=..., help="GCS parquet output path"),
) -> None:
    """
    Build a graph, assign IDs, and post-process the results.

    This function:
      1) Builds a graph and assigns IDs to the linked offers.
      3) Post-processes the graph matching results.
      4) Saves the cleaned results to the specified output path.

    Args:
        input_path (str): The GCS path to the input parquet file containing linked offers.
        output_path (str): The GCS path to save the output parquet file with processed results.
    """
    run(
        input_path=input_path,
        output_path=output_path,
    )


if __name__ == "__main__":
    app()
