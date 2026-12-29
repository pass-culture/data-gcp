import logging
from datetime import date, datetime, timedelta

import pandas as pd
import typer

from orchestrations_client import (
    METRICS,
    OrchestrationsClient,
    is_push_campaign,
    may_have_stats_since,
    to_message_rows,
    to_orchestration_row,
    to_stats_rows,
)
from utils import access_secret_data, bigquery_load_job

logger = logging.getLogger(__name__)

SCHEMAS = {
    "batch_orchestrations": {
        "orchestration_id": "STRING",
        "type": "STRING",
        "name": "STRING",
        "status": "STRING",
        "source": "STRING",
        "created_date": "STRING",
        "start_time": "STRING",
        "end_time": "STRING",
        "channels": "STRING",
        "platforms": "STRING",
        "labels": "STRING",
        "update_date": "DATE",
    },
    "batch_orchestrations_stats": {
        "date": "STRING",
        "orchestration_id": "STRING",
        "breakdown": "STRING",
        "breakdown_id": "STRING",
        "platform": "STRING",
        **{metric: "INTEGER" for metric in METRICS},
        "update_date": "DATE",
    },
    "batch_orchestrations_messages": {
        "orchestration_id": "STRING",
        "version": "STRING",
        "platform": "STRING",
        "title": "STRING",
        "body": "STRING",
        "deeplink": "STRING",
        "utm_campaign": "STRING",
        "update_date": "DATE",
    },
}


def to_dataframe(rows, schema, update_date):
    """Builds a dataframe with exactly the columns of `schema`, even without rows."""
    df = pd.DataFrame(rows, columns=list(schema)).assign(update_date=update_date)
    integers = [column for column, type_ in schema.items() if type_ == "INTEGER"]
    return df.astype({column: "Int64" for column in integers})


def extract(client, start_date, end_date):
    orchestrations = client.list_orchestrations()
    stats_rows, message_rows = [], []
    for orchestration in orchestrations:
        if not may_have_stats_since(orchestration, start_date):
            continue
        stats = client.get_stats(orchestration["id"], start_date, end_date)
        stats_rows.extend(to_stats_rows(stats))
        if is_push_campaign(orchestration):
            campaign = client.get_push_campaign(orchestration["id"])
            message_rows.extend(to_message_rows(campaign))
    return {
        "batch_orchestrations": [to_orchestration_row(o) for o in orchestrations],
        "batch_orchestrations_stats": stats_rows,
        "batch_orchestrations_messages": message_rows,
    }


def main(
    gcp_project_id: str,
    env_short_name: str,
    lookback_days: int = typer.Option(30, min=1, max=180),
):
    try:
        client = OrchestrationsClient(
            rest_api_key=access_secret_data(
                gcp_project_id, f"batch-cep-rest-api-key-{env_short_name}"
            ),
            project_key=access_secret_data(
                gcp_project_id, f"batch-cep-project-key-{env_short_name}"
            ),
        )
        today = date.today()
        tables = extract(client, today - timedelta(days=lookback_days), today)
        for table_name, rows in tables.items():
            schema = SCHEMAS[table_name]
            print(f"Loading {len(rows)} rows in {table_name}")
            bigquery_load_job(
                df=to_dataframe(rows, schema, today),
                partition_date=datetime.combine(today, datetime.min.time()),
                partitioning_field="update_date",
                gcp_project_id=gcp_project_id,
                dataset=f"raw_{env_short_name}",
                table_name=table_name,
                schema=schema,
            )
    except Exception as e:
        logger.exception(f"ETL job failed: {e}")
        raise typer.Exit(code=1) from e


if __name__ == "__main__":
    typer.run(main)
