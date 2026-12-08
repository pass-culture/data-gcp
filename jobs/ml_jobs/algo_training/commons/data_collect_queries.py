import json
import subprocess
from functools import partial
from multiprocessing import cpu_count
from multiprocessing.pool import ThreadPool

import pandas as pd
from loguru import logger

from commons.constants import GCP_PROJECT_ID


def get_data_from_bigquery(
    dataset: str,
    table_name: str,
    max_limit: int = None,
    subcategory_ids: str = None,
    event_day_number: str = None,
):
    query_filter = ""
    limit_filter = ""
    if subcategory_ids:
        # Convert list to tuple to use BigQuery's list format
        subcategory_ids = tuple(json.loads(subcategory_ids))
        query_filter += f"WHERE offer_subcategory_id in {subcategory_ids}"
    if event_day_number:
        # Filter the event date by the last 'event_day_number' days
        query_filter += "WHERE " if len(query_filter) == 0 else " AND "
        query_filter += (
            f"event_date >= DATE_ADD(CURRENT_DATE(), INTERVAL -{event_day_number} DAY) "
        )
    if max_limit:
        limit_filter = f"LIMIT {max_limit}"
    query = f"""
        SELECT * FROM `{GCP_PROJECT_ID}.{dataset}.{table_name}` {query_filter} {limit_filter}
    """
    data = pd.read_gbq(query)
    return data


def read_parquet(file, columns=None):
    logger.info(f"Read.. {file}")
    return pd.read_parquet(file, columns=columns)


def list_parquet_files(storage_path, table_name):
    """Parquet files of a table exported to storage (`<storage_path>/<table_name>/`)."""
    bucket_name = f"{storage_path}/{table_name}/*.parquet"
    result = subprocess.run(["gsutil", "ls", bucket_name], stdout=subprocess.PIPE)
    return [file.strip().decode("utf-8") for file in result.stdout.splitlines()]


def read_from_gcs(
    storage_path,
    table_name,
    parallel=True,
    max_process=cpu_count() - 1,
    columns=None,
):
    """Reads every parquet file of a table, shuffled. `columns`: only these columns.

    Files are read in parallel threads, not processes: a process would copy its whole
    DataFrame back to the parent (pickling), doubling the memory while reading.
    """
    files = list_parquet_files(storage_path, table_name)

    if parallel and len(files) > max_process // 2:
        logger.info(f"Will load {len(files)} with {max_process} threads...")
        with ThreadPool(processes=max_process) as pool:
            frames = pool.map(partial(read_parquet, columns=columns), files)
    else:
        frames = [pd.read_parquet(file, columns=columns) for file in files]
    return pd.concat(frames, ignore_index=True).sample(frac=1).reset_index(drop=True)
