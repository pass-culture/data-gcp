"""Export the data.gouv.fr resources from BigQuery to local CSV files.

One CSV per resource (`<resource>.csv`), UTF-8, comma separated, header row,
ISO dates, lowercase booleans and empty cells for missing values, as expected by
data.gouv.fr (csv-detective) and the Table Schemas in `data_gouv/schemas`.

Data is published each semester: `--last-month` is the last month of the
publication (June or December), later months are left out. The resources on schools
(column `scholar_year`) stop at the last school year closed by then.

The resources and their columns are read from the latest version of each schema: a
table or a column without a schema never reaches a CSV.

    uv run python -I data_gouv/export_csv.py --out-dir <dir> --last-month 2026-06
    # before the tables exist, from the dbt compiled SQL:
    uv run python -I data_gouv/export_csv.py --out-dir <dir> \
        --last-month 2026-06 --compiled-dir orchestration/dags/data_gcp_dbt/target/compiled/data_gcp_dbt/models/export/data_gouv
"""

import argparse
import csv
import datetime
import json
import sys
from pathlib import Path

from google.cloud import bigquery

SCHEMAS_DIR = Path(__file__).resolve().parent / "schemas"


def resource_columns():
    """resource -> columns of its latest schema, the month column first."""
    columns = {}
    for folder in sorted(path for path in SCHEMAS_DIR.iterdir() if path.is_dir()):
        latest = max(
            folder.iterdir(),
            key=lambda path: [int(part) for part in path.name.split(".")],
        )
        schema = json.loads((latest / "schema.json").read_text(encoding="utf-8"))
        columns[folder.name] = [field["name"] for field in schema["fields"]]
    return columns


def last_published_month(columns, last_month):
    """Last month of a resource: the August of the last closed school year for schools.

    >>> last_published_month(["partition_month"], datetime.date(2026, 6, 1))
    datetime.date(2026, 6, 1)
    >>> last_published_month(["scholar_year"], datetime.date(2026, 6, 1))
    datetime.date(2025, 8, 1)
    >>> last_published_month(["scholar_year"], datetime.date(2026, 12, 1))
    datetime.date(2026, 8, 1)
    """
    if "scholar_year" not in columns:
        return last_month
    year = last_month.year if last_month.month >= 8 else last_month.year - 1
    return datetime.date(year, 8, 1)


def format_value(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime.date):
        return value.isoformat()
    return value


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--project", default="passculture-data-prod")
    parser.add_argument("--dataset", default="export_data_gouv_prod")
    parser.add_argument("--compiled-dir", type=Path)
    parser.add_argument(
        "--last-month",
        required=True,
        type=lambda v: datetime.datetime.strptime(v, "%Y-%m").date(),
        help="last published month, YYYY-MM (end of the semester: 06 or 12)",
    )
    args = parser.parse_args()

    client = bigquery.Client(project=args.project)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    for resource, columns in resource_columns().items():
        month_col = columns[0]
        if args.compiled_dir:
            source = f"({(args.compiled_dir / f'exp_data_gouv__{resource}.sql').read_text()})"
        else:
            source = f"`{args.project}.{args.dataset}.{resource}`"
        rows = client.query(
            f"select {', '.join(columns)} from {source}"
            f" where {month_col} <= @last_month"
            f" order by {', '.join(columns)}",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter(
                        "last_month",
                        "DATE",
                        last_published_month(columns, args.last_month),
                    )
                ]
            ),
        ).result()
        path = args.out_dir / f"{resource}.csv"
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow([field.name for field in rows.schema])
            n, months = 0, set()
            for row in rows:
                writer.writerow([format_value(v) for v in row.values()])
                months.add(row[month_col])
                n += 1
        if not n:
            sys.exit(f"{resource}: no row, nothing to publish")
        print(
            f"{path}: {n} rows, {path.stat().st_size / 1e6:.1f} MB, "
            f"{min(months)} to {max(months)}"
        )


if __name__ == "__main__":
    main()
