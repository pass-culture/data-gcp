import re
from pathlib import Path

import tomlkit
import yaml
from packaging.requirements import Requirement

CONSTRAINTS_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "configs" / "constraint_dependencies.yaml"
)


def load_constraint_dependencies() -> list[dict]:
    """Load the shared org-wide constraint-dependencies list.

    Each entry is a dict with a `spec` (PEP 508 requirement string) and a
    `reason` (why the floor exists, rendered as a trailing TOML comment).
    """
    config = yaml.safe_load(CONSTRAINTS_CONFIG_PATH.read_text())
    return config["constraints"]


def load_exclude_newer() -> str:
    """Load the shared dependency cooldown, e.g. "7 days"."""
    config = yaml.safe_load(CONSTRAINTS_CONFIG_PATH.read_text())
    return config["exclude_newer"]


def ensure_exclude_newer(path: Path, value: str, dry_run: bool) -> bool:
    """Set [tool.uv] exclude-newer in `path` if it is missing.

    The key goes right under the [tool.uv] header: Semgrep's
    uv-missing-dependency-cooldown rule only looks between that header and
    the next "[", so it must come before any array or sub-table.

    Additive only: an existing value is left untouched, and a file without a
    [project] table (not a uv project) is skipped. Returns whether the file
    was (or, if dry_run, would be) changed.
    """
    text = path.read_text()
    doc = tomlkit.parse(text)
    if "project" not in doc or "exclude-newer" in doc.get("tool", {}).get("uv", {}):
        return False

    line = f'exclude-newer = "{value}"\n'
    text, found = re.subn(
        r"^\[tool\.uv\][^\n]*\n", rf"\g<0>{line}", text, count=1, flags=re.M
    )
    if not found:
        text = f"{text.rstrip()}\n\n[tool.uv]\n{line}"
    if not dry_run:
        path.write_text(text)
    return True


def package_name(spec: str) -> str:
    return Requirement(spec).name.lower()


def sync_one(path: Path, constraints: list[dict], dry_run: bool) -> list[str]:
    """Add any constraints missing from `path`'s [tool.uv] constraint-dependencies.

    Additive only: a package already listed (at any version) is left
    untouched. Preserves all existing formatting/comments via tomlkit.
    Returns the list of specs that were (or, if dry_run, would be) added.
    """
    doc = tomlkit.parse(path.read_text())

    tool_table = doc.get("tool")
    if tool_table is None:
        tool_table = tomlkit.table()
        doc["tool"] = tool_table

    uv_table = tool_table.get("uv")
    if uv_table is None:
        uv_table = tomlkit.table()
        tool_table["uv"] = uv_table

    existing = uv_table.get("constraint-dependencies")
    existing_names = set()
    if existing is not None:
        for item in existing:
            try:
                existing_names.add(package_name(str(item)))
            except Exception:
                continue
    else:
        existing = tomlkit.array()
        existing.multiline(True)

    added = []
    for constraint in constraints:
        name = package_name(constraint["spec"])
        if name in existing_names:
            continue
        existing.add_line(constraint["spec"], comment=constraint["reason"])
        added.append(constraint["spec"])

    if added:
        uv_table["constraint-dependencies"] = existing
        if not dry_run:
            path.write_text(tomlkit.dumps(doc))

    return added


def merge_toml_tool_tables(path: Path, extra_toml_text: str) -> None:
    """Merge another TOML fragment's [tool.*] tables into `path`.

    A plain text append breaks the moment both files declare the same table
    (e.g. two [tool.uv] headers, which TOML rejects as a duplicate key). This
    merges one level under [tool.*] instead: an existing table (like
    `tool.uv` after `sync_one` added `constraint-dependencies`) gets the
    extra fragment's keys merged in; a table not yet present is inserted
    wholesale, nested sub-tables included.
    """
    main_doc = tomlkit.parse(path.read_text())
    extra_doc = tomlkit.parse(extra_toml_text)

    main_tool = main_doc.get("tool")
    if main_tool is None:
        main_tool = tomlkit.table()
        main_doc["tool"] = main_tool

    for key, value in extra_doc.get("tool", {}).items():
        if key in main_tool:
            for sub_key, sub_value in value.items():
                main_tool[key][sub_key] = sub_value
        else:
            main_tool[key] = value

    path.write_text(tomlkit.dumps(main_doc))
