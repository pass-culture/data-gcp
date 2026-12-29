"""Retrieval commands: build-index (LanceDB index of the targets) and candidates (ANN search)."""

import typer

from src.constants import PARQUET_BATCH_SIZE
from src.retrieval.candidates import run as run_candidates
from src.retrieval.index import run as run_build_index

app = typer.Typer()


@app.command("build-index", help=run_build_index.__doc__)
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
    run_build_index(
        input_path=input_path,
        linkage_type=linkage_type,
        batch_size=batch_size,
    )


@app.command("candidates", help=run_candidates.__doc__)
def candidates(
    batch_size: int = typer.Option(default=..., help="Batch size"),
    linkage_type: str = typer.Option(default=..., help="Linkage type"),
    input_path: str = typer.Option(default=..., help="Input table path"),
    output_path: str = typer.Option(default=..., help="Output table path"),
) -> None:
    run_candidates(
        batch_size=batch_size,
        linkage_type=linkage_type,
        input_path=input_path,
        output_path=output_path,
    )


if __name__ == "__main__":
    app()
