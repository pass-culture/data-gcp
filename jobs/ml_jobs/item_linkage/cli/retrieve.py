"""Retrieval commands: build-index (LanceDB index of the targets) and candidates (ANN search)."""

import typer

from src.constants import PARQUET_BATCH_SIZE
from src.retrieval.candidates import run as run_candidates
from src.retrieval.index import run as run_build_index

app = typer.Typer()


@app.command("build-index")
def build_index(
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
    run_build_index(
        input_path=input_path,
        linkage_type=linkage_type,
        batch_size=batch_size,
    )


@app.command("candidates")
def candidates(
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
    run_candidates(
        batch_size=batch_size,
        linkage_type=linkage_type,
        input_path=input_path,
        output_path=output_path,
    )


if __name__ == "__main__":
    app()
