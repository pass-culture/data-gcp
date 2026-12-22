"""Entry point of the item linkage CLI: <prog> <domain> <command> [args]...

Each domain has its typer commands in cli/<domain>.py (arguments and I/O only)
and its logic in src/<domain>/.
"""

import typer

from cli import evaluation, matching, preprocessing, tracking

app = typer.Typer()
app.add_typer(preprocessing.app, name="preprocessing")
app.add_typer(matching.app, name="matching")
app.add_typer(evaluation.app, name="evaluation")
app.add_typer(tracking.app, name="tracking")


if __name__ == "__main__":
    app()
