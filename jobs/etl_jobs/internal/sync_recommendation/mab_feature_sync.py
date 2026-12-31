"""Explicit, isolated MAB snapshot export and atomic PostgreSQL publication."""

import argparse
import json
import logging
import math
import re
import uuid
from datetime import date, datetime, time, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2 import sql
from psycopg2.extras import Json, execute_values

from services.database import BigQueryService, CloudSQLService
from services.storage import StorageService
from utils.constant import ENV_SHORT_NAME, PROJECT_NAME, RECOMMENDATION_SQL_INSTANCE
from utils.secret import access_secret_data

logger = logging.getLogger(__name__)

# (BigQuery type, PostgreSQL type). Order is also the Parquet and INSERT contract.
COLUMNS = {
    "user_id": ("STRING", "text"),
    "feature_as_of_timestamp": ("TIMESTAMP", "timestamp with time zone"),
    "two_tower_embedding": ("FLOAT64[]", "double precision[]"),
    "two_tower_status": ("STRING", "text"),
    "two_tower_train_date": ("DATE", "date"),
    "two_tower_mlflow_run_id": ("STRING", "text"),
    "two_tower_latest_dated_train_date": ("DATE", "date"),
    "two_tower_undated_row_count": ("INT64", "bigint"),
    "two_tower_age_days": ("INT64", "bigint"),
    "two_tower_embedding_dimension": ("INT64", "bigint"),
    "semantic_embedding_last_5": ("FLOAT64[]", "double precision[]"),
    "semantic_status": ("STRING", "text"),
    "semantic_row_count": ("INT64", "bigint"),
    "semantic_selected_interaction_count": ("INT64", "bigint"),
    "semantic_unordered_interaction_count": ("INT64", "bigint"),
    "semantic_invalid_embedding_count": ("INT64", "bigint"),
    "semantic_latest_interaction_timestamp": ("TIMESTAMP", "timestamp with time zone"),
    "semantic_oldest_embedding_date": ("DATE", "date"),
    "semantic_newest_embedding_date": ("DATE", "date"),
    "diversity_state": ("JSON", "jsonb"),
    "diversity_status": ("STRING", "text"),
    "diversity_interaction_count": ("INT64", "bigint"),
    "diversity_unknown_timestamp_count": ("INT64", "bigint"),
    "diversity_incomplete_interaction_count": ("INT64", "bigint"),
    "diversity_unknown_offer_update_date_count": ("INT64", "bigint"),
    "diversity_dimension_value_count": ("INT64", "bigint"),
    "diversity_latest_interaction_timestamp": ("TIMESTAMP", "timestamp with time zone"),
    "diversity_oldest_offer_update_date": ("DATE", "date"),
    "diversity_newest_offer_update_date": ("DATE", "date"),
}
TABLE = "public.mab_user_features"
MARKER = "sync_recommendation:mab_user_features:v1"
STATUSES = {
    "two_tower": {
        "valid",
        "missing",
        "ambiguous_date",
        "duplicate_latest_date",
        "empty_embedding",
        "invalid_embedding",
    },
    "semantic": {
        "valid",
        "missing",
        "duplicate",
        "incomplete_diagnostics",
        "unknown_timestamp",
        "non_five_history",
        "invalid_embedding",
        "invalid_vector",
    },
    "diversity": {
        "valid",
        "missing_history",
        "unknown_timestamp",
        "incomplete_metadata",
    },
}


def validate_source_schema(schema, serialized_json=False):
    aliases = {"FLOAT": "FLOAT64", "INTEGER": "INT64"}
    actual = {}
    for field in schema:
        field_type = aliases.get(field.field_type.upper(), field.field_type.upper())
        actual[field.name] = field_type + ("[]" if field.mode == "REPEATED" else "")
    expected = {name: types[0] for name, types in COLUMNS.items()}
    if serialized_json:
        expected["diversity_state"] = "STRING"
    if actual != expected:
        raise ValueError(
            f"MAB source schema mismatch: expected {expected}, got {actual}"
        )


def normalize_row(row, cutoff):
    if not isinstance(row["user_id"], str) or not row["user_id"].strip():
        raise ValueError("Missing user_id")
    if row["feature_as_of_timestamp"] != cutoff:
        raise ValueError("Feature cutoff does not match the requested date")
    for prefix, statuses in STATUSES.items():
        if row[f"{prefix}_status"] not in statuses:
            raise ValueError(f"Unknown {prefix} status")
    for prefix, column in (
        ("two_tower", "two_tower_embedding"),
        ("semantic", "semantic_embedding_last_5"),
    ):
        vector = row[column]
        if row[f"{prefix}_status"] == "valid":
            if not vector or any(v is None or not math.isfinite(v) for v in vector):
                raise ValueError(f"Invalid {column}")
            if prefix == "semantic" and len(vector) != 128:
                raise ValueError("Invalid semantic vector dimension")
            if (
                prefix == "two_tower"
                and len(vector) != row["two_tower_embedding_dimension"]
            ):
                raise ValueError("Invalid Two-Tower vector dimension")
        else:
            # BigQuery's Parquet export may turn a NULL array into an empty array.
            if vector:
                raise ValueError(f"Unexpected {column} for invalid status")
            row[column] = None
    state = row["diversity_state"]
    if state is not None:
        state = json.loads(state)
        if not isinstance(state, dict):
            raise ValueError("Diversity state must be a JSON object")
        row["diversity_state"] = Json(state)
    if (row["diversity_status"] == "valid") != (state is not None):
        raise ValueError("Diversity state does not match its status")
    return tuple(row[name] for name in COLUMNS)


def publish(connection, rows, expected_rows, cutoff, warn_age_days):
    """Load and validate in a private stage; replace the dedicated table in one transaction."""
    definitions = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(types[1]))
        for name, types in COLUMNS.items()
    )
    names = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))
    table = sql.Identifier("public", "mab_user_features")
    create_stage = sql.SQL(
        "CREATE TEMP TABLE mab_feature_stage ({}, PRIMARY KEY (user_id)) ON COMMIT DROP"
    ).format(definitions)
    create_table = sql.SQL("CREATE TABLE {} ({}, PRIMARY KEY (user_id))").format(
        table, definitions
    )
    comment_table = sql.SQL("COMMENT ON TABLE {} IS %s").format(table)
    insert_snapshot = sql.SQL(
        "INSERT INTO {} ({}) SELECT {} FROM mab_feature_stage"
    ).format(table, names, names)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (MARKER,))
            # SQL composition uses only constant types and quoted identifiers above.
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            cursor.execute(create_stage)
            loaded = 0
            for batch in rows:
                normalized = [normalize_row(row, cutoff) for row in batch]
                if normalized:
                    execute_values(
                        cursor,
                        sql.SQL("INSERT INTO mab_feature_stage ({}) VALUES %s").format(
                            names
                        ),
                        normalized,
                    )
                    loaded += len(normalized)
            if expected_rows <= 0 or loaded != expected_rows:
                raise ValueError(
                    f"Incomplete MAB snapshot: expected {expected_rows}, loaded {loaded}"
                )
            cursor.execute(
                """SELECT min(two_tower_train_date), max(two_tower_train_date),
                          count(*) FILTER (WHERE two_tower_status = 'valid' AND two_tower_train_date IS NULL),
                          count(*) FILTER (WHERE two_tower_status = 'valid' AND two_tower_age_days > %s)
                   FROM mab_feature_stage""",
                (warn_age_days,),
            )
            oldest, newest, undated, old = cursor.fetchone()
            logger.info(
                "Two-Tower train date range: %s to %s; %s valid vectors undated",
                oldest,
                newest,
                undated,
            )
            if old or undated:
                logger.warning(
                    "MAB feature freshness: %s valid vectors older than %s days; %s undated",
                    old,
                    warn_age_days,
                    undated,
                )
            cursor.execute("SELECT to_regclass(%s)", (TABLE,))
            if cursor.fetchone()[0] is None:
                # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                cursor.execute(create_table)
                # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                cursor.execute(comment_table, (MARKER,))
            else:
                cursor.execute(
                    "SELECT obj_description(to_regclass(%s), 'pg_class')", (TABLE,)
                )
                if cursor.fetchone()[0] != MARKER:
                    raise ValueError("Existing MAB table is not owned by this sync")
                cursor.execute(
                    """SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
                       FROM pg_catalog.pg_attribute a
                       WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
                       ORDER BY a.attnum""",
                    (TABLE,),
                )
                if cursor.fetchall() != [
                    (name, types[1]) for name, types in COLUMNS.items()
                ]:
                    raise ValueError("Existing MAB table schema mismatch")
                cursor.execute(
                    "SELECT max(feature_as_of_timestamp) FROM public.mab_user_features"
                )
                current = cursor.fetchone()[0]
                if current is not None and current > cutoff:
                    raise ValueError("Refusing to overwrite a newer MAB snapshot")
            cursor.execute("DELETE FROM public.mab_user_features")
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
            cursor.execute(insert_snapshot)
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def sync(project_id, bucket_path, execution_date, database_url, warn_age_days):
    if not project_id or not re.fullmatch(r"[a-z][a-z0-9-]*[a-z0-9]", project_id):
        raise ValueError("Invalid GCP project ID")
    if ENV_SHORT_NAME not in {"dev", "stg"}:
        raise ValueError("MAB sync is restricted to dev/stg")
    if warn_age_days < 0:
        raise ValueError("Freshness warning threshold must be non-negative")
    storage = StorageService(project_id)
    bucket_name, folder = storage.extract_bucket_name_and_folder_path(bucket_path)
    if not folder.strip("/") or any(c in folder for c in "*?#"):
        raise ValueError("A concrete, non-root GCS prefix is required")
    bq = BigQueryService(project_id)
    source = f"{project_id}.ml_feat_{ENV_SHORT_NAME}.mab_user_features"
    run_id = uuid.uuid4().hex
    snapshot = f"{project_id}.tmp_{ENV_SHORT_NAME}.mab_features_{run_id}"
    prefix = f"{folder.strip('/')}/mab_features_{run_id}/part-"
    bucket = storage.client.bucket(bucket_name)
    select = ", ".join(
        "TO_JSON_STRING(`diversity_state`) AS `diversity_state`"
        if name == "diversity_state"
        else f"`{name}`"
        for name in COLUMNS
    )
    try:
        validate_source_schema(bq.client.get_table(source).schema)
        bq.execute_query(
            f"SELECT {select} FROM `{source}`", params={"destination": snapshot}
        )
        snapshot_table = bq.client.get_table(snapshot)
        validate_source_schema(snapshot_table.schema, serialized_json=True)
        expected = snapshot_table.num_rows
        if not expected:
            raise ValueError("Empty MAB snapshot")
        bq.export_data(snapshot, f"gs://{bucket_name}/{prefix}*.parquet")
        blobs = list(bucket.list_blobs(prefix=prefix))
        if not blobs or any(not blob.name.endswith(".parquet") for blob in blobs):
            raise ValueError("Missing or unexpected MAB export shards")

        def batches():
            for blob in blobs:
                parquet = pq.ParquetFile(pa.BufferReader(blob.download_as_bytes()))
                if parquet.schema_arrow.names != list(COLUMNS):
                    raise ValueError("MAB Parquet schema mismatch")
                for batch in parquet.iter_batches(batch_size=1000):
                    yield batch.to_pylist()

        connection = CloudSQLService({"database_url": database_url})._get_connection()
        try:
            cutoff = datetime.combine(execution_date, time.min, tzinfo=timezone.utc)
            publish(connection, batches(), expected, cutoff, warn_age_days)
        finally:
            connection.close()
        logger.info("Published %s MAB feature rows for %s", expected, execution_date)
    finally:
        bq.client.delete_table(snapshot, not_found_ok=True)
        bq.close()
        storage.client.close()


def main():
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket-path", required=True, help="Dedicated GCS export prefix"
    )
    parser.add_argument(
        "--date", required=True, type=date.fromisoformat, help="UTC cutoff YYYY-MM-DD"
    )
    parser.add_argument(
        "--warn-embedding-age-days",
        required=True,
        type=int,
        help="Freshness warning threshold (not an exclusion)",
    )
    args = parser.parse_args()
    if ENV_SHORT_NAME not in {"dev", "stg"}:
        raise ValueError("MAB sync is restricted to dev/stg")
    database_url = access_secret_data(
        PROJECT_NAME, f"{RECOMMENDATION_SQL_INSTANCE}_database_url"
    )
    if not database_url:
        raise RuntimeError("Recommendation database secret unavailable")
    sync(
        PROJECT_NAME,
        args.bucket_path,
        args.date,
        database_url,
        args.warn_embedding_age_days,
    )


if __name__ == "__main__":
    main()
