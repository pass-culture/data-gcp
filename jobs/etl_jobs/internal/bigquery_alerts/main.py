import json
import os

import pandas as pd
import typer
from sandbox import sandbox_stale_tables
from utils import (
    get_datasets_to_scan,
    get_last_update_date,
    get_last_writer,
    get_schedule_mapping,
    get_table_schedule,
    table_name_contains_partition_date,
)

# Tables to exclude manually
TABLES_TO_EXCLUDE = [
    f"raw_{os.environ.get('ENV_SHORT_NAME')}.export_errors",
]

# KubernetesPodOperator(do_xcom_push=True) pushes the content of this file as XCom.
XCOM_RETURN_PATH = "/airflow/xcom/return.json"


def run(
    dry_run: bool = typer.Option(
        True,
        "--dry-run/--no-dry-run",
        help="Only report the stale tables that would be moved to sandbox.",
    ),
):
    datasets_to_scan = get_datasets_to_scan()

    table_last_update_df = get_last_update_date(datasets_to_scan)

    table_schedule_df = get_table_schedule()

    df = table_last_update_df.merge(
        table_schedule_df, on=["table_schema", "table_name"], how="left"
    ).assign(
        full_table_name=lambda _df: _df["table_schema"] + "." + _df["table_name"],
        schedule_tag=lambda _df: _df["schedule_tag"].fillna("default"),
        last_modified_time=lambda _df: pd.to_datetime(
            _df["last_modified_time"]
        ).dt.tz_localize(None),
        is_partition_table=lambda _df: _df["table_name"].apply(
            table_name_contains_partition_date
        ),
    )

    warning_tables = df[
        df["last_modified_time"] < df["schedule_tag"].map(get_schedule_mapping())
    ]

    warning_tables = warning_tables[
        ~warning_tables.is_partition_table
        & ~warning_tables.full_table_name.isin(TABLES_TO_EXCLUDE)
    ].sort_values("last_modified_time")

    warning_tables = warning_tables.merge(
        get_last_writer(warning_tables["full_table_name"].to_list()),
        on="full_table_name",
        how="left",
    )

    # JSON-serializable native types only: the Airflow alert task reads the XCom with ast.literal_eval.
    warning_tables_list = [
        {
            "table": row.full_table_name,
            "last_modified": row.last_modified_time.strftime("%Y-%m-%d"),
            "days_since_update": int(
                (pd.Timestamp.now() - row.last_modified_time).days
            ),
            "schedule": row.schedule_tag,
            "last_writer": row.last_writer
            if isinstance(row.last_writer, str)
            else None,
        }
        for row in warning_tables.itertuples()
    ]

    sandbox_stale_tables(warning_tables_list, dry_run)

    print(f"{warning_tables_list}")

    if os.path.isdir(os.path.dirname(XCOM_RETURN_PATH)):
        with open(XCOM_RETURN_PATH, "w") as f:
            json.dump(warning_tables_list, f)

    return f"{warning_tables_list}"


if __name__ == "__main__":
    typer.run(run)
