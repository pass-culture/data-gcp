import typer

from src.retrieval.candidates import run

app = typer.Typer()


@app.command()
def main(
    batch_size: int = typer.Option(default=..., help="Batch size"),
    linkage_type: str = typer.Option(default=..., help="Linkage type"),
    input_path: str = typer.Option(default=..., help="Input table path"),
    output_path: str = typer.Option(default=..., help="Output table path"),
) -> None:
    """
    Generate semantic candidates for linkage,

    This function:
      1) Loads a semantic model based on the specified linkage type.
      2) Reads the input data in chunks of size batch_size.
      3) Generates semantic candidates using the model.
      4) Saves or uploads the resulting data to the specified output path.

    Args:
        batch_size (int): The size of each batch for reading the input data.
        linkage_type (str): The type of linkage (e.g., for different model behaviors).
        input_path (str): The path to the table or file containing input data.
        output_path (str): The path where the output table will be saved.
    """
    run(
        batch_size=batch_size,
        linkage_type=linkage_type,
        input_path=input_path,
        output_path=output_path,
    )


if __name__ == "__main__":
    app()
