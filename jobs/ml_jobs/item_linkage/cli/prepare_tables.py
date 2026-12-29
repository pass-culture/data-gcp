from typing import Optional

import typer

from src.constants import PARQUET_BATCH_SIZE
from src.preprocessing.tables import run

app = typer.Typer()


@app.command(help=run.__doc__)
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
