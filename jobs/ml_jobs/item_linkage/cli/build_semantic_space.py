import typer

from src.constants import PARQUET_BATCH_SIZE
from src.retrieval.index import run

# add_completion=False: same --help as the former `typer.run(main)` script.
app = typer.Typer(add_completion=False)


@app.command()
def main(
    input_path: str = typer.Option(
        default=...,
        help="GCS parquet path",
    ),
    linkage_type: str = typer.Option(
        default="product", help="Type of linkage to perform"
    ),
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet file",
    ),
) -> None:
    """
    Create the LanceDB table

    This function:
      1) Downloads and prepares the table from the specified input path.
      2) Creates the LanceDB table with the specified linkage type.

    Args:
        input_path (str): The GCS path to the parquet file.
        linkage_type (str): The type of linkage to perform.
        batch_size (int): The batch size for reading the parquet file.
    """
    run(
        input_path=input_path,
        linkage_type=linkage_type,
        batch_size=batch_size,
    )


if __name__ == "__main__":
    app()
