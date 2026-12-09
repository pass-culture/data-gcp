"""Read the BigQuery tables, write the files to a folder or to GCS."""

import json
from pathlib import Path
from typing import Any

from google.cloud import bigquery, storage

from core.blocks import Row
from core.config import TABLES


class StaleTableError(ValueError):
    """A table is not at the month asked for: dbt has not run for it yet."""


def read_tables(
    project: str, dataset: str, last_month: str, table_prefix: str = ""
) -> dict[str, list[Row]]:
    """All rows of every table, checking that each holds the month asked for."""
    client = bigquery.Client(project=project)
    rows_by_table = {}
    for table in TABLES:
        source = f"`{project}.{dataset}.{table_prefix}{table}`"
        rows = [dict(row) for row in client.query(f"select * from {source}").result()]
        months = {str(row["last_month"])[:7] for row in rows if "last_month" in row}
        if months and months != {last_month}:
            raise StaleTableError(
                f"{source} is at {sorted(months)}, not {last_month}: "
                f"run dbt with --vars '{{observatory_last_month: {last_month}}}'"
            )
        rows_by_table[table] = rows
    return rows_by_table


def to_json(content: Any) -> bytes:
    return (json.dumps(content, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def write_folder(files: dict[str, Any], folder: Path) -> None:
    for path, content in files.items():
        target = folder / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(to_json(content))


def write_bucket(files: dict[str, Any], bucket_name: str, folder: str) -> None:
    """Upload every file under gs://<bucket>/<folder>/, never cached by browsers."""
    bucket = storage.Client().bucket(bucket_name)
    for path, content in files.items():
        blob = bucket.blob(f"{folder.strip('/')}/{path}".lstrip("/"))
        blob.cache_control = "no-cache"
        blob.upload_from_string(
            to_json(content), content_type="application/json; charset=utf-8"
        )
