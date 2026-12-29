import typer

from src.clustering.graph import run

app = typer.Typer()


@app.command(help=run.__doc__)
def main(
    input_path: str = typer.Option(default=..., help="GCS parquet path"),
    output_path: str = typer.Option(default=..., help="GCS parquet output path"),
) -> None:
    run(
        input_path=input_path,
        output_path=output_path,
    )


if __name__ == "__main__":
    app()
