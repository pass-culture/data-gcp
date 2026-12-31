"""Entry point of the item_linkage job: python main.py <command> [options].

`start_run` (MLflow run of the DAG run), `preprocess` and `report` (after the last
workflow: docs/design/observability.md) run once for every workflow.
Every other command is a workflow step,
named as in the `steps` of configs/workflows/*.yaml and of the DAG's
LINKAGE_WORKFLOWS: python main.py <step> --workflow <name> --run-path <gs://...>.
Each command is the typer app of one cli/<module>.py. Only the requested module is
imported, so a command does not load the heavy dependencies of the others
(LanceDB, MLflow, matplotlib...).
"""

import importlib
import sys
from pathlib import Path

# command -> loader of its cli module: start_run, preprocess, one per pipeline step
# (src.config.STEPS), then report.
# Each loader imports a literal module name, so the import stays lazy and no user
# input ever reaches import_module.
COMMANDS = {
    "start_run": lambda: importlib.import_module("cli.start_run"),
    "preprocess": lambda: importlib.import_module("cli.preprocess"),
    "select": lambda: importlib.import_module("cli.select"),
    "retrieve": lambda: importlib.import_module("cli.retrieve"),
    "match": lambda: importlib.import_module("cli.match"),
    "cluster": lambda: importlib.import_module("cli.cluster"),
    "assign_ids": lambda: importlib.import_module("cli.assign_ids"),
    "evaluate": lambda: importlib.import_module("cli.evaluate"),
    "report": lambda: importlib.import_module("cli.report"),
}


def main() -> None:
    """Dispatch `main.py <command> ...` to the typer app of that command."""
    prog = Path(sys.argv[0]).name
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        sys.stderr.write(f"Usage: {prog} {{{'|'.join(COMMANDS)}}} [options]\n")
        sys.exit(1)
    command = sys.argv.pop(1)
    app = COMMANDS[command]().app
    app(prog_name=f"{prog} {command}")


if __name__ == "__main__":
    main()
