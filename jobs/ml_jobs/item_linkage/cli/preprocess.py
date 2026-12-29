import typer

from src.constants import PARQUET_BATCH_SIZE
from src.preprocessing.catalog import run

app = typer.Typer()


@app.command()
def main(
    input_path: str = typer.Option(..., help="Path to the input catalog"),
    output_path: str = typer.Option(..., help="Path to save the processed catalog"),
    batch_size: int = typer.Option(
        default=PARQUET_BATCH_SIZE,
        help="Batch size for reading the parquet file",
    ),
):
    """
    Process the input catalog in batches: clean the tables and L2-normalize the embeddings.
    Args:
        input_path (str): Path to the input catalog.
        output_path (str): Path to save the processed catalog.
        batch_size (int): Number of rows to process per chunk when reading the Parquet file.
    """
    run(
        input_path=input_path,
        output_path=output_path,
        batch_size=batch_size,
    )


if __name__ == "__main__":
    app()
