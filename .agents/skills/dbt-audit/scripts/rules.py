# /// script
# requires-python = ">=3.11"
# ///
"""Check the dbt models against the project's modelling rules, from `target/manifest.json`.

The rules are in `RULES` below and explained in `../references/rules.md`:
naming (`<raw|int|mrt|exp|ml>_<domain>__<name>`), which layer may read which (the KPI chain
`int_kpi__* → metrics_* → exp_base__* → outputs`, marts read only `int_*`), marts are leaves,
marts are documented.

Usage, from the repo root, after `uv run dbt parse` in `orchestration/dags/data_gcp_dbt`:

    uv run --script .agents/skills/dbt-audit/scripts/rules.py                  # models changed vs origin/master
    uv run --script .agents/skills/dbt-audit/scripts/rules.py --all            # every model
    uv run --script .agents/skills/dbt-audit/scripts/rules.py --all --summary  # counts per rule
    uv run --script .agents/skills/dbt-audit/scripts/rules.py --select mrt_global__booking --json

Exit code: 1 when a selected model breaks a rule, 0 otherwise.

Sample output:

    mart_reads_only_int  mrt_global__venue reads mrt_global__offer (mart)
    mart_is_leaf         int_global__stock reads mrt_global__offer (mart)
    2 violation(s) in 2 model(s) — see .agents/skills/dbt-audit/references/rules.md
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

DBT_DIR = Path("orchestration/dags/data_gcp_dbt")
Manifest = dict[str, Any]


@dataclass(frozen=True)
class Model:
    """A dbt model as the rules see it: its name, layer folder, parents and documentation."""

    name: str
    folder: str
    parents: tuple[str, ...]
    description: str = ""
    columns: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class LayerRule:
    """Models whose name matches `child` may read only parents matching one of `may_read`.

    Patterns are `fnmatch` globs on the parent name; `seed:*`, `source:<source>.*` and `snapshot:*`
    match those node types. Seeds (`SEEDS`) are allowed to every layer, without being listed."""

    code: str
    child: str
    may_read: tuple[str, ...]
    why: str


@dataclass(frozen=True)
class Violation:
    """One rule broken by one model."""

    code: str
    model: str
    detail: str


# Layer folder → the name prefix its models carry (`<prefix>_<domain>__<name>`).
NAMING: dict[str, str] = {
    "raw": "raw",
    "intermediate": "int",
    "mart": "mrt",
    "export": "exp",
    "machine_learning": "ml",
}
NAME_RE = re.compile(
    r"^(?P<prefix>[a-z]+)_(?P<domain>[a-z0-9_]+?)__(?P<name>[a-z0-9_]+)$"
)

# Reference data every layer may read: dbt seeds, the `seed` source dataset, and their int_seed__ models.
SEEDS: tuple[str, ...] = ("seed:*", "source:seed.*", "int_seed__*")

# Checked in order, the first rule whose `child` matches applies.
_METRICS_LAYER = ("metrics_*", "statistical_secret__*", "perturbation_*")
RULES: tuple[LayerRule, ...] = (
    LayerRule(
        "kpi_reads_only_int",
        "int_kpi__*",
        ("int_*",),
        "KPI rules read the cleaned int_* layer, never a mart, legacy or raw table.",
    ),
    LayerRule(
        "metrics_reads_only_kpi",
        "metrics_*",
        ("int_kpi__*", *_METRICS_LAYER),
        "metrics_* relays int_kpi__* (secret tables included).",
    ),
    LayerRule(
        "exp_base_reads_only_metrics",
        "exp_base__*",
        (*_METRICS_LAYER, "exp_base__*"),
        "The public base applies the statistical secret once, on metrics_*.",
    ),
    LayerRule(
        "output_reads_only_exp_base",
        "exp_vidoc__*",
        ("exp_base__*", "exp_vidoc__*"),
        "Outputs never re-mask: they read the base.",
    ),
    LayerRule(
        "output_reads_only_exp_base",
        "exp_data_gouv__*",
        ("exp_base__*", "exp_data_gouv__*"),
        "Outputs never re-mask: they read the base.",
    ),
    LayerRule(
        "output_reads_only_exp_base",
        "external_reporting*",
        ("exp_base__*", "external_reporting*"),
        "Outputs never re-mask: they read the base.",
    ),
    LayerRule(
        "mart_reads_only_int",
        "mrt_*",
        ("int_*",),
        "A mart is a view of the int_* layer for its readers (Metabase, Looker, Cassis).",
    ),
)


def node_name(unique_id: str) -> str:
    """The name a rule pattern matches for a manifest node id.

    >>> node_name("model.data_gcp_dbt.int_kpi__beneficiary")
    'int_kpi__beneficiary'
    >>> node_name("seed.data_gcp_dbt.region_department")
    'seed:region_department'
    >>> node_name("source.data_gcp_dbt.raw.applicative_database_user")
    'source:raw.applicative_database_user'
    """
    kind, _project, *rest = unique_id.split(".")
    if kind == "model":
        return rest[-1]
    return f"{kind}:{'.'.join(rest)}"


def matches(name: str, patterns: tuple[str, ...]) -> bool:
    """True when `name` matches one of the globs.

    >>> matches("int_global__stock", ("int_*",))
    True
    >>> matches("mrt_global__offer", ("int_*",))
    False
    """
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


def models_from_manifest(manifest: Manifest) -> dict[str, Model]:
    """Every model of the project (packages excluded), keyed by name.

    >>> m = {"metadata": {"project_name": "data_gcp_dbt"}, "nodes": {
    ...   "model.data_gcp_dbt.mrt_global__venue": {"resource_type": "model", "name": "mrt_global__venue",
    ...     "package_name": "data_gcp_dbt", "original_file_path": "models/mart/global/mrt_global__venue.sql",
    ...     "depends_on": {"nodes": ["model.data_gcp_dbt.int_global__venue"]}, "description": "Venues.",
    ...     "columns": {"venue_id": {"description": "The venue."}}},
    ...   "model.elementary.dbt_models": {"resource_type": "model", "name": "dbt_models",
    ...     "package_name": "elementary", "original_file_path": "models/x.sql", "depends_on": {"nodes": []}}}}
    >>> models_from_manifest(m)["mrt_global__venue"]
    Model(name='mrt_global__venue', folder='mart', parents=('int_global__venue',), description='Venues.', columns=(('venue_id', 'The venue.'),))
    >>> len(models_from_manifest(m))
    1
    """
    project = manifest["metadata"]["project_name"]
    out: dict[str, Model] = {}
    for node in manifest["nodes"].values():
        if node["resource_type"] != "model" or node.get("package_name") != project:
            continue
        parts = node["original_file_path"].split("/")
        folder = parts[1] if parts[0] == "models" and len(parts) > 2 else ""
        out[node["name"]] = Model(
            name=node["name"],
            folder=folder,
            parents=tuple(node_name(p) for p in node["depends_on"]["nodes"]),
            description=node.get("description") or "",
            columns=tuple(
                (c, (v.get("description") or ""))
                for c, v in (node.get("columns") or {}).items()
            ),
        )
    return out


def check_naming(model: Model) -> list[Violation]:
    """`<prefix>_<domain>__<name>`, with the prefix of the model's layer folder.

    >>> check_naming(Model("int_global__stock", "intermediate", ()))
    []
    >>> check_naming(Model("int_stock", "intermediate", ()))[0].detail
    'int_stock: expected int_<domain>__<name>'
    >>> check_naming(Model("int_global__stock", "mart", ()))[0].detail
    'int_global__stock: a model in mart/ is named mrt_<domain>__<name>'
    >>> check_naming(Model("adage_involved_student", "legacy", ()))
    []
    """
    prefix = NAMING.get(model.folder)
    if prefix is None:
        return []
    match = NAME_RE.match(model.name)
    if not match:
        return [
            Violation(
                "naming",
                model.name,
                f"{model.name}: expected {prefix}_<domain>__<name>",
            )
        ]
    if match["prefix"] != prefix:
        return [
            Violation(
                "naming",
                model.name,
                f"{model.name}: a model in {model.folder}/ is named {prefix}_<domain>__<name>",
            )
        ]
    return []


def check_layers(model: Model) -> list[Violation]:
    """The first `RULES` entry whose `child` matches the model: every parent must be allowed.

    >>> check_layers(Model("mrt_global__venue", "mart", ("int_global__venue", "source:seed.region_department")))
    []
    >>> [v.detail for v in check_layers(Model("mrt_global__venue", "mart", ("mrt_global__offer",)))]
    ['mrt_global__venue reads mrt_global__offer']
    >>> check_layers(Model("ml_reco__item", "machine_learning", ("mrt_global__offer",)))
    []
    """
    rule = next((r for r in RULES if fnmatch.fnmatchcase(model.name, r.child)), None)
    if rule is None:
        return []
    allowed = rule.may_read + SEEDS
    return [
        Violation(rule.code, model.name, f"{model.name} reads {parent}")
        for parent in model.parents
        if not matches(parent, allowed)
    ]


def check_mart_is_leaf(model: Model) -> list[Violation]:
    """No model reads a mart: marts are for their readers (BI, Cassis), not for other models.

    >>> [v.detail for v in check_mart_is_leaf(Model("int_global__stock", "intermediate", ("mrt_global__offer",)))]
    ['int_global__stock reads mrt_global__offer (mart)']
    >>> check_mart_is_leaf(Model("int_global__stock", "intermediate", ("int_global__offer",)))
    []
    """
    return [
        Violation("mart_is_leaf", model.name, f"{model.name} reads {parent} (mart)")
        for parent in model.parents
        if parent.startswith("mrt_")
    ]


def check_mart_documented(model: Model) -> list[Violation]:
    """A mart has a description and every column a description of more than 10 characters.

    >>> check_mart_documented(Model("mrt_a__b", "mart", (), "Bookings per day.", (("booking_id", "The booking."),)))
    []
    >>> [v.detail for v in check_mart_documented(Model("mrt_a__b", "mart", (), "", (("x", ""),)))]
    ['mrt_a__b: no model description', 'mrt_a__b: 1 column(s) without description: x']
    """
    if model.folder != "mart":
        return []
    out = []
    if len(model.description.strip()) < 10:
        out.append(
            Violation(
                "mart_documented", model.name, f"{model.name}: no model description"
            )
        )
    bare = [c for c, d in model.columns if len(d.strip()) <= 10]
    if bare or not model.columns:
        listed = ", ".join(bare) if bare else "no column documented"
        out.append(
            Violation(
                "mart_documented",
                model.name,
                f"{model.name}: {len(bare)} column(s) without description: {listed}",
            )
        )
    return out


CHECKS = (check_naming, check_layers, check_mart_is_leaf, check_mart_documented)


def audit(models: dict[str, Model], selected: set[str] | None) -> list[Violation]:
    """Every violation of the selected models (all when `selected` is None), in model order.

    >>> ms = {"mrt_a__b": Model("mrt_a__b", "mart", ("mrt_a__c",), "Bookings per day.", (("x", "An id, unique."),)),
    ...       "mrt_a__c": Model("mrt_a__c", "mart", ("int_a__c",), "Offers per day.", (("y", "An id, unique."),))}
    >>> [(v.code, v.model) for v in audit(ms, None)]
    [('mart_reads_only_int', 'mrt_a__b'), ('mart_is_leaf', 'mrt_a__b')]
    >>> audit(ms, {"mrt_a__c"})
    []
    """
    out: list[Violation] = []
    for name in sorted(models):
        if selected is None or name in selected:
            for check in CHECKS:
                out.extend(check(models[name]))
    return out


def changed_model_names(paths: list[str]) -> set[str]:
    """Model names from changed file paths: the SQL file stem, under the dbt `models/` folder.

    >>> sorted(changed_model_names([
    ...   "orchestration/dags/data_gcp_dbt/models/mart/global/mrt_global__venue.sql",
    ...   "orchestration/dags/data_gcp_dbt/models/mart/global/_schema/mrt_global__venue.yml",
    ...   "orchestration/dags/jobs/dbt/dbt_run.py"]))
    ['mrt_global__venue']
    """
    prefix = f"{DBT_DIR}/models/"
    return {Path(p).stem for p in paths if p.startswith(prefix) and p.endswith(".sql")}


def git_changed_files(base: str) -> list[str]:
    """Files changed on this branch since it left `base`."""
    out = subprocess.run(
        ["git", "diff", "--name-only", f"{base}...HEAD"],
        capture_output=True,
        text=True,
        check=True,
    )
    return out.stdout.split()


def main() -> int:
    """Parse arguments, read the manifest, print the violations of the selected models."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--all", action="store_true", help="every model")
    group.add_argument("--select", nargs="+", help="these model names")
    parser.add_argument(
        "--base",
        default="origin/master",
        help="branch to diff against (default origin/master)",
    )
    parser.add_argument("--manifest", default=str(DBT_DIR / "target/manifest.json"))
    parser.add_argument(
        "--summary", action="store_true", help="counts per rule instead of the list"
    )
    parser.add_argument("--json", action="store_true", help="JSON on stdout")
    args = parser.parse_args()

    manifest_path = Path(args.manifest)
    if not manifest_path.exists():
        print(
            f"{manifest_path} is missing: run `uv run dbt parse` in {DBT_DIR}",
            file=sys.stderr,
        )
        return 2
    models = models_from_manifest(json.loads(manifest_path.read_text()))
    selected = (
        None
        if args.all
        else set(args.select or changed_model_names(git_changed_files(args.base)))
    )
    violations = audit(models, selected)

    if args.json:
        print(json.dumps([asdict(v) for v in violations], indent=1))
    elif args.summary:
        for code, n in Counter(v.code for v in violations).most_common():
            print(f"{code:28} {n}")
    else:
        for v in violations:
            print(f"{v.code:28} {v.detail}")
    if not args.json:
        scope = (
            "all models" if selected is None else f"{len(selected)} selected model(s)"
        )
        n_models = len({v.model for v in violations})
        print(
            f"{len(violations)} violation(s) in {n_models} model(s), {scope} — "
            "see .agents/skills/dbt-audit/references/rules.md",
            file=sys.stderr,
        )
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
