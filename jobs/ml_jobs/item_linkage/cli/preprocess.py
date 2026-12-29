import typer

from src.constants import PARQUET_BATCH_SIZE
from src.preprocessing.catalog import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    input_path: str = typer.Option(..., help="Path to the input catalog"),
    output_path: str = typer.Option(..., help="Path to save the processed catalog"),
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet file",
    ),
):
    run(
        input_path=input_path,
        output_path=output_path,
        batch_size=batch_size,
    )


if __name__ == "__main__":
    app()
