"""Entry point of the item_linkage job: python main.py <command> [options].

Each command is the typer app of one cli/<module>.py, with the options of the
script it replaces. Only the requested module is imported, so a command does not
load the heavy dependencies of the others (LanceDB, MLflow, matplotlib...).
"""

import importlib
import sys
from pathlib import Path

# command -> loader of its cli module. Command names are the former script names,
# with dashes. Each loader imports a literal module name, so the import stays lazy
# and no user input ever reaches import_module.
COMMANDS = {
    "preprocess": lambda: importlib.import_module("cli.preprocess"),
    "prepare-tables": lambda: importlib.import_module("cli.prepare_tables"),
    "build-semantic-space": lambda: importlib.import_module("cli.build_semantic_space"),
    "linkage-candidates": lambda: importlib.import_module("cli.linkage_candidates"),
    "link-items": lambda: importlib.import_module("cli.link_items"),
    "assign-linked-ids": lambda: importlib.import_module("cli.assign_linked_ids"),
    "evaluate": lambda: importlib.import_module("cli.evaluate"),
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
