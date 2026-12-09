"""Check the files against the data contract shared with the front team.

The contract is schema/observatory.schema.json (JSON Schema 2020-12). Adding a
field is a minor version; renaming or removing one is a major version, agreed
with the front team first.
"""

import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

SCHEMA_PATH = Path(__file__).parent.parent / "schema" / "observatory.schema.json"

# Definition of the schema that each file must match.
DEFINITIONS = {
    "manifest.json": "manifest_file",
    "territories.json": "territories_file",
}
PAGE_DEFINITION = "territory_file"


def load_schema(path: Path = SCHEMA_PATH) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def contract_errors(files: dict[str, Any], schema: dict | None = None) -> list[str]:
    """One message per error, '<file> <path in the file>: <error>'; empty if valid."""
    schema = schema or load_schema()
    errors = []
    for path, content in files.items():
        definition = DEFINITIONS.get(path, PAGE_DEFINITION)
        validator = Draft202012Validator(
            {"$ref": f"#/$defs/{definition}", "$defs": schema["$defs"]}
        )
        for error in validator.iter_errors(content):
            location = "/".join(str(part) for part in error.absolute_path)
            errors.append(f"{path} {location}: {error.message}")
    return errors
