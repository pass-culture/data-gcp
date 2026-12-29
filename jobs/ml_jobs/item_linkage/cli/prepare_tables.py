from typing import Optional

import typer

from src.constants import PARQUET_BATCH_SIZE
from src.preprocessing.tables import run

app = typer.Typer()


@app.command()
def main(
    linkage_type: str = typer.Option("true", help="Type of linkage to perform"),
    input_candidates_path: str = typer.Option(..., help="Path to the input catalog"),
    output_candidates_path: str = typer.Option(
        ..., help="Path to save the processed catalog"
    ),
    input_sources_path: Optional[str] = typer.Option(
        None, help="Path to the input catalog"
    ),
    output_sources_path: Optional[str] = typer.Option(
        None, help="Path to save the processed catalog"
    ),
    batch_size: int = typer.Option(
        PARQUET_BATCH_SIZE, help="Batch size for reading the parquet file"
    ),
    unmatched_elements_path: Optional[str] = typer.Option(
        None, help="Unmatched elements"
    ),
):
    """
    Prepare tables for the specified linkage type by reading input data,
    processing offers and sources, and optionally merging unmatched elements.

    This function:
      1) Reads the necessary Parquet data from the given input paths.
      2) Processes or transforms the data as needed for the specified linkage type.
      3) Saves or returns the resulting tables in the specified output paths.
      4) Optionally handles unmatched elements if provided.

    Args:
        linkage_type (str): The type of linkage to prepare tables for.
        input_offers_path (str, optional): Path to the input offers catalog.
        output_offers_path (str, optional): Path where processed offers are saved.
        input_sources_path (str, optional): Path to the input catalog.
        output_sources_path (str, optional): Path to save the processed catalog.
        batch_size (int): The number of rows to read per batch from Parquet.
        unmatched_elements_path (str, optional): Path to any unmatched elements to be handled.

    """
    run(
        linkage_type=linkage_type,
        input_candidates_path=input_candidates_path,
        output_candidates_path=output_candidates_path,
        input_sources_path=input_sources_path,
        output_sources_path=output_sources_path,
        batch_size=batch_size,
        unmatched_elements_path=unmatched_elements_path,
    )


if __name__ == "__main__":
    app()
