"""Export the Portraits de territoire JSON files of the institutional site.

Reads the tables of the dataset export_institutional_{env} (dbt models
exp_institutional__*, tag portraits), builds one file per page with `blocks.py`,
validates every file against `schema/portraits.schema.json`, then writes them to a
local folder or to GCS:

    <destination>/<period>/manifest.json
    <destination>/<period>/territoires.json
    <destination>/<period>/territories/<code>.json

Nothing is written when one file is invalid. The tables must hold the requested
month (dbt var portraits_last_month, by default the month before the run date).

Local run, from orchestration/dags (only on dev or stg data):

    uv run python -I -m dependencies.export_portraits.export \\
        --project passculture-data-ehp --dataset export_institutional_stg \\
        --last-month 2026-11 --out-dir /tmp/portraits --codes D69 R84 FR
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
from typing import Any, Iterable

from dependencies.export_portraits.blocks import TABLES, build_files, period_of

SCHEMA_PATH = Path(__file__).parent / "schema" / "portraits.schema.json"


def load_schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def validate_files(files: dict[str, Any], schema: dict | None = None) -> list[str]:
    """Errors of every file against the contract, empty when all are valid."""
    from jsonschema import Draft202012Validator

    schema = schema or load_schema()
    definitions = {
        "manifest.json": "manifest_file",
        "territoires.json": "territoires_file",
    }
    errors = []
    for path, content in files.items():
        definition = definitions.get(path, "territory_file")
        validator = Draft202012Validator(
            {"$ref": f"#/$defs/{definition}", "$defs": schema["$defs"]}
        )
        for error in validator.iter_errors(content):
            location = "/".join(str(p) for p in error.absolute_path)
            errors.append(f"{path} {location}: {error.message}")
    return errors


def read_tables(
    project: str, dataset: str, last_month: str, table_prefix: str = ""
) -> dict[str, list[dict]]:
    """Rows of every table; fails when a table is not at the requested month."""
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    rows_by_table: dict[str, list[dict]] = {}
    for table in TABLES:
        source = f"`{project}.{dataset}.{table_prefix}{table}`"
        rows = [dict(row) for row in client.query(f"select * from {source}").result()]
        if table != "territory":
            months = {str(row["last_month"])[:7] for row in rows}
            if months and months != {last_month}:
                raise ValueError(
                    f"{source} is at {sorted(months)}, not {last_month}: run dbt "
                    f"with --vars '{{portraits_last_month: {last_month}}}'"
                )
        rows_by_table[table] = rows
    return rows_by_table


def serialize(content: Any) -> bytes:
    return (json.dumps(content, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def write_local(files: dict[str, Any], out_dir: Path) -> None:
    for path, content in files.items():
        target = out_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(serialize(content))


def write_gcs(files: dict[str, Any], bucket_name: str, prefix: str) -> None:
    from google.cloud import storage

    bucket = storage.Client().bucket(bucket_name)
    for path, content in files.items():
        blob = bucket.blob(f"{prefix.rstrip('/')}/{path}")
        blob.cache_control = "no-cache"
        blob.upload_from_string(
            serialize(content), content_type="application/json; charset=utf-8"
        )


def export(
    project: str,
    dataset: str,
    last_month: str,
    out_dir: Path | None = None,
    bucket: str | None = None,
    prefix: str = "observatoire/portraits",
    codes: Iterable[str] | None = None,
    table_prefix: str = "",
) -> dict[str, Any]:
    """Build, validate and write the files of a period. Returns the files."""
    rows_by_table = read_tables(project, dataset, last_month, table_prefix)
    files = build_files(
        rows_by_table, last_month, dt.datetime.now(dt.timezone.utc), codes
    )
    errors = validate_files(files)
    if errors:
        raise ValueError(
            f"{len(errors)} contract errors, nothing written:\n"
            + "\n".join(errors[:50])
        )
    period = period_of(last_month)
    if out_dir:
        write_local(files, out_dir / period)
    if bucket:
        write_gcs(files, bucket, f"{prefix}/{period}")
    return files


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--project", required=True)
    parser.add_argument("--dataset", required=True, help="export_institutional_<env>")
    parser.add_argument("--last-month", required=True, help="YYYY-MM")
    parser.add_argument("--out-dir", type=Path)
    parser.add_argument("--bucket", help="GCS bucket, without gs://")
    parser.add_argument("--prefix", default="observatoire/portraits")
    parser.add_argument("--codes", nargs="*", help="only these territory files")
    parser.add_argument(
        "--table-prefix",
        default="",
        help="exp_institutional__ for the local dbt target (tables keep their name)",
    )
    args = parser.parse_args()
    if not args.out_dir and not args.bucket:
        parser.error("give --out-dir or --bucket")
    files = export(
        args.project,
        args.dataset,
        args.last_month,
        args.out_dir,
        args.bucket,
        args.prefix,
        args.codes,
        args.table_prefix,
    )
    print(f"{len(files)} files for {period_of(args.last_month)}")


if __name__ == "__main__":
    main()
