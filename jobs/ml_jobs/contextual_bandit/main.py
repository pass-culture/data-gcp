"""Typer dispatcher for local contextual-bandit training and evaluation."""

import typer
from cli.evaluate import run as evaluate
from cli.train import run as train

app = typer.Typer(help="Contextual Thompson Sampling offline ML workflows.")
app.command("train")(train)
app.command("evaluate")(evaluate)


def main() -> None:
    """Run the CLI dispatcher."""
    app()


if __name__ == "__main__":
    main()
