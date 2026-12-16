from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from .config import (
    COPY_JOB_POLL_INTERVAL_SECONDS,
    DEFAULT_COPY_PARALLELISM,
    ESTIMATED_TRANSFER_USD_PER_GIB,
    CopyPlan,
    DagCopyConfig,
    EnvironmentConfig,
    JobLogConfig,
    TableCopyEstimate,
)
from .monitoring import (
    build_copy_log_row,
    ensure_job_log_table,
    write_copy_job_log,
)

LOGGER = logging.getLogger(__name__)


def estimate_table_copy_cost(table: bigquery.Table) -> tuple[int, float]:
    """Return the estimated bytes and USD price for one table copy."""

    estimated_bytes = table.num_bytes or 0
    estimated_price_usd = (estimated_bytes / 1024**3) * ESTIMATED_TRANSFER_USD_PER_GIB
    return estimated_bytes, estimated_price_usd


def build_copy_plan(
    client: bigquery.Client,
    environment: EnvironmentConfig,
    dag_copy_config: DagCopyConfig,
) -> CopyPlan:
    """Build the full copy plan for a DAG, with a per-table cost estimate.

    Every dataset declared for the DAG (``source_dataset`` and
    ``additional_datasets``) is resolved independently, with its own locations.
    """

    tables: list[TableCopyEstimate] = []
    for dataset, table_names in dag_copy_config.tables_by_dataset().items():
        source_dataset_id = environment.source_dataset_id(dataset)
        destination_dataset_id = environment.destination_dataset_id(dataset)
        source_dataset_obj = client.get_dataset(
            f"{environment.source_project}.{source_dataset_id}"
        )
        destination_dataset_obj = client.get_dataset(
            f"{environment.destination_project}.{destination_dataset_id}"
        )

        for table_name in table_names:
            source_ref = bigquery.TableReference.from_string(
                f"{environment.source_project}.{source_dataset_id}.{table_name}"
            )
            source_table = client.get_table(source_ref)
            estimated_bytes, estimated_price_usd = estimate_table_copy_cost(
                source_table
            )
            tables.append(
                TableCopyEstimate(
                    dataset=dataset,
                    table_name=table_name,
                    row_count=source_table.num_rows or 0,
                    estimated_bytes=estimated_bytes,
                    estimated_price_usd=estimated_price_usd,
                    source_location=source_dataset_obj.location,
                    destination_location=destination_dataset_obj.location,
                )
            )

    return CopyPlan(tables=tables)


def display_copy_plan(dag_name: str, plan: CopyPlan) -> None:
    """Print a detailed, per-table cost breakdown of the planned copy."""

    locations = ", ".join(f"{src} -> {dst}" for src, dst in plan.location_pairs)
    print(f"\nCopy plan for DAG '{dag_name}' ({locations}):")
    print(f"{'TABLE':<60} {'ROWS':>15} {'BYTES':>18} {'EST. USD':>12}")
    print("-" * 107)
    for table in plan.tables:
        print(
            f"{table.dataset + '.' + table.table_name:<60} "
            f"{table.row_count:>15,} "
            f"{table.estimated_bytes:>18,} "
            f"{table.estimated_price_usd:>12.4f}"
        )
    print("-" * 107)
    print(
        f"{'TOTAL (' + str(len(plan.tables)) + ' tables)':<60} "
        f"{plan.total_rows:>15,} "
        f"{plan.total_bytes:>18,} "
        f"{plan.total_price_usd:>12.4f}"
    )
    print(
        f"Estimated transfer price = {ESTIMATED_TRANSFER_USD_PER_GIB:.2f} $/GiB "
        f"({locations}).\n"
    )


def confirm_copy_plan(assume_yes: bool) -> bool:
    """Ask the user to confirm the copy unless ``assume_yes`` is set."""

    if assume_yes:
        return True

    answer = input("Proceed with the copy? [y/N] ").strip().lower()
    return answer in {"y", "yes"}


def wait_for_job(job: bigquery.job.CopyJob) -> None:
    """Poll a BigQuery job until completion and log its state along the way."""

    while not job.done():
        time.sleep(COPY_JOB_POLL_INTERVAL_SECONDS)
        job.reload()
        LOGGER.info("BigQuery copy job %s state=%s", job.job_id, job.state)

    job.result()
    LOGGER.info(
        "BigQuery copy job %s finished with state=%s; manual status check: bq show --job --project_id=%s --location=%s %s",
        job.job_id,
        job.state,
        job.project,
        getattr(job, "location", "unknown"),
        job.job_id,
    )


def get_partition_row_counts(
    client: bigquery.Client,
    table_ref: bigquery.TableReference,
    location: str,
) -> dict[str, int]:
    """Return {partition_id: total_rows} from metadata (no table scan)."""

    query = f"""
        SELECT partition_id, total_rows
        FROM `{table_ref.project}.{table_ref.dataset_id}.INFORMATION_SCHEMA.PARTITIONS`
        WHERE table_name = @table_name
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("table_name", "STRING", table_ref.table_id)
        ]
    )
    rows = client.query(query, location=location, job_config=job_config).result()
    return {row.partition_id: row.total_rows or 0 for row in rows}


def get_content_fingerprint(
    client: bigquery.Client,
    table_ref: bigquery.TableReference,
    location: str,
) -> tuple[int, int | None]:
    """Return (row_count, order-independent hash of every row). Full table scan."""

    query = f"""
        SELECT
            COUNT(*) AS row_count,
            BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(t))) AS fingerprint
        FROM `{table_ref.project}.{table_ref.dataset_id}.{table_ref.table_id}` AS t
    """
    row = next(iter(client.query(query, location=location).result()))
    return row.row_count, row.fingerprint


def check_copy_succeeded(
    client: bigquery.Client,
    source_ref: bigquery.TableReference,
    destination_ref: bigquery.TableReference,
    source_table: bigquery.Table,
    destination_table: bigquery.Table,
    source_location: str,
    destination_location: str,
    deep_check_max_bytes: int = 0,
) -> None:
    """
    Checks:
    - row count
    - schema names/types/modes
    - row count of every partition (time or range partitioned tables)
    - optional content fingerprint for tables up to ``deep_check_max_bytes``
    """

    if source_table.num_rows != destination_table.num_rows:
        raise ValueError(
            f"Row count mismatch after copy for {source_ref.path}: "
            f"{source_table.num_rows} != {destination_table.num_rows}"
        )
    LOGGER.info("%s rows copied", destination_table.num_rows)

    source_schema = {
        field.name: (field.field_type, field.mode) for field in source_table.schema
    }
    destination_schema = {
        field.name: (field.field_type, field.mode) for field in destination_table.schema
    }
    if source_schema != destination_schema:
        missing_columns = sorted(set(source_schema) - set(destination_schema))
        type_mismatches = sorted(
            column_name
            for column_name in set(source_schema) & set(destination_schema)
            if source_schema[column_name] != destination_schema[column_name]
        )
        raise ValueError(
            "Schema mismatch after copy for "
            f"{source_ref.path}: missing={missing_columns}, "
            f"type_mismatches={type_mismatches}"
        )

    is_partitioned = (
        source_table.time_partitioning is not None
        or source_table.range_partitioning is not None
    )
    if is_partitioned:
        source_partitions = get_partition_row_counts(
            client, source_ref, source_location
        )
        destination_partitions = get_partition_row_counts(
            client, destination_ref, destination_location
        )
        mismatches = sorted(
            partition_id
            for partition_id in set(source_partitions) | set(destination_partitions)
            if source_partitions.get(partition_id)
            != destination_partitions.get(partition_id)
        )
        if mismatches:
            raise ValueError(
                f"Partition mismatch after copy for {source_ref.path}: "
                f"{len(mismatches)} partition(s) differ, first ones: {mismatches[:10]}"
            )
        LOGGER.info("%s partition(s) checked", len(source_partitions))

    if not deep_check_max_bytes:
        return
    if (source_table.num_bytes or 0) > deep_check_max_bytes:
        LOGGER.info(
            "Content fingerprint skipped for %s (bigger than the deep check limit)",
            source_ref.path,
        )
        return

    source_fingerprint = get_content_fingerprint(client, source_ref, source_location)
    destination_fingerprint = get_content_fingerprint(
        client, destination_ref, destination_location
    )
    if source_fingerprint != destination_fingerprint:
        raise ValueError(
            f"Content fingerprint mismatch after copy for {source_ref.path}: "
            f"{source_fingerprint} != {destination_fingerprint}"
        )
    LOGGER.info("Content fingerprint OK for %s", source_ref.path)


def copy_table(
    client: bigquery.Client,
    environment: EnvironmentConfig,
    dag_name: str,
    source_dataset: str,
    table_name: str,
    source_location: str,
    destination_location: str,
    job_log_table: bigquery.TableReference | None = None,
    deep_check_max_bytes: int = 0,
) -> None:
    """Copy one table from the source project to the destination project."""

    started_at = time.monotonic()
    started_at_utc = datetime.now(timezone.utc)
    source_dataset_id = environment.source_dataset_id(source_dataset)
    destination_dataset_id = environment.destination_dataset_id(source_dataset)

    source_ref = bigquery.TableReference.from_string(
        f"{environment.source_project}.{source_dataset_id}.{table_name}"
    )
    destination_ref = bigquery.TableReference.from_string(
        f"{environment.destination_project}.{destination_dataset_id}.{table_name}"
    )

    copy_job: bigquery.job.CopyJob | None = None
    source_row_count: int | None = None
    destination_row_count: int | None = None
    estimated_bytes = 0
    estimated_price_usd = 0.0
    copy_status = "FAILED"
    error_message: str | None = None

    try:
        source_table = client.get_table(source_ref)
        source_row_count = source_table.num_rows
        estimated_bytes, estimated_price_usd = estimate_table_copy_cost(source_table)

        copy_job = client.copy_table(
            source_ref,
            destination_ref,
            location=source_location,
            job_config=bigquery.CopyJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            ),
        )
        LOGGER.info(
            "Submitted BigQuery copy job for %s.%s: job_id=%s project=%s location=%s source=%s destination=%s",
            source_dataset_id,
            table_name,
            copy_job.job_id,
            environment.destination_project,
            source_location,
            source_ref,
            destination_ref,
        )
        LOGGER.info(
            "Manual follow-up: bq show --job --project_id=%s --location=%s %s",
            environment.destination_project,
            source_location,
            copy_job.job_id,
        )

        if job_log_table is not None:
            try:
                write_copy_job_log(
                    client,
                    job_log_table,
                    build_copy_log_row(
                        dag_name=dag_name,
                        copy_status="STARTED",
                        job_id=copy_job.job_id,
                        source_ref=source_ref,
                        destination_ref=destination_ref,
                        source_row_count=source_row_count,
                        destination_row_count=None,
                        estimated_bytes=estimated_bytes,
                        estimated_price_usd=estimated_price_usd,
                        started_at_utc=started_at_utc,
                    ),
                )
                LOGGER.info(
                    "Persisted STARTED copy log row for job %s",
                    copy_job.job_id,
                )
            except Exception:
                LOGGER.exception(
                    "Failed to persist STARTED copy log for %s.%s",
                    source_ref.dataset_id,
                    table_name,
                )

        wait_for_job(copy_job)

        destination_table = client.get_table(destination_ref)
        destination_row_count = destination_table.num_rows
        check_copy_succeeded(
            client,
            source_ref,
            destination_ref,
            source_table,
            destination_table,
            source_location,
            destination_location,
            deep_check_max_bytes=deep_check_max_bytes,
        )
        copy_status = "SUCCESS"
        LOGGER.info(
            "All copy checks OK for %s.%s (rows copied=%s)",
            source_ref.dataset_id,
            table_name,
            destination_table.num_rows,
        )
    except Exception as exc:
        error_message = str(exc)
        raise
    finally:
        ended_at_utc = datetime.now(timezone.utc)
        elapsed_seconds = time.monotonic() - started_at
        LOGGER.info(
            "Copy attempt for %s.%s took %.2fs",
            source_ref.dataset_id,
            table_name,
            elapsed_seconds,
        )
        if job_log_table is not None:
            try:
                write_copy_job_log(
                    client,
                    job_log_table,
                    build_copy_log_row(
                        dag_name=dag_name,
                        copy_status=copy_status,
                        job_id=getattr(copy_job, "job_id", None),
                        source_ref=source_ref,
                        destination_ref=destination_ref,
                        source_row_count=source_row_count,
                        destination_row_count=destination_row_count,
                        estimated_bytes=estimated_bytes,
                        estimated_price_usd=estimated_price_usd,
                        started_at_utc=started_at_utc,
                        ended_at_utc=ended_at_utc,
                        duration_seconds=elapsed_seconds,
                        error_message=error_message,
                    ),
                )
                LOGGER.info(
                    "Persisted copy log row to %s",
                    job_log_table.path,
                )
            except Exception:
                LOGGER.exception(
                    "Failed to persist copy log for %s.%s",
                    source_ref.dataset_id,
                    table_name,
                )


def copy_dag_tables(
    environment: EnvironmentConfig,
    dag_name: str,
    dag_copy_config: DagCopyConfig,
    job_log_config: JobLogConfig | None = None,
    assume_yes: bool = False,
    parallelism: int = DEFAULT_COPY_PARALLELISM,
    deep_check_max_gib: float = 0,
    only_tables: set[str] | None = None,
    skip_ok: bool = False,
) -> None:
    """Copy every table declared for a migrated DAG, several tables at a time.

    ``only_tables`` restricts the copy to these tables (``table`` or
    ``dataset.table``). ``skip_ok`` skips tables whose destination already
    passes the verification, so a failed run can be resumed without recopying
    what succeeded. A copy job is atomic (WRITE_TRUNCATE): a failed table is
    either untouched or fully copied, never half copied.
    """

    if not dag_copy_config.has_tables:
        LOGGER.info("No tables to copy for this DAG.")
        return

    client = bigquery.Client(project=environment.destination_project)

    if only_tables:
        # Filter before building the plan: the plan queries every source table,
        # so excluded tables (possibly missing in this env) must not be looked up.
        grouped = dag_copy_config.tables_by_dataset()
        unknown = only_tables - {
            name
            for dataset, names in grouped.items()
            for table_name in names
            for name in (table_name, f"{dataset}.{table_name}")
        }
        if unknown:
            raise ValueError(
                f"Unknown table(s) for DAG '{dag_name}': {sorted(unknown)}"
            )
        selected = {
            dataset: tuple(
                table_name
                for table_name in names
                if table_name in only_tables or f"{dataset}.{table_name}" in only_tables
            )
            for dataset, names in grouped.items()
        }
        dag_copy_config = DagCopyConfig(
            source_dataset=dag_copy_config.source_dataset,
            tables_to_copy=selected.get(dag_copy_config.source_dataset, ()),
            additional_datasets={
                dataset: names
                for dataset, names in selected.items()
                if dataset != dag_copy_config.source_dataset and names
            },
        )
        if not dag_copy_config.has_tables:
            LOGGER.info("No table matches --tables.")
            return

    plan = build_copy_plan(client, environment, dag_copy_config)

    if skip_ok:
        running = get_running_copy_destinations(client)
        deep_bytes = int(deep_check_max_gib * 1024**3)
        remaining = []
        for table in plan.tables:
            status, detail = verify_table(
                client,
                environment,
                table.dataset,
                table.table_name,
                table.source_location,
                table.destination_location,
                running,
                deep_bytes,
            )
            if status == "OK":
                LOGGER.info(
                    "Skipping %s.%s: already copied and verified (%s)",
                    table.dataset,
                    table.table_name,
                    detail,
                )
            else:
                if status == "RUNNING":
                    LOGGER.warning(
                        "%s.%s has a copy job still running; skipping it.",
                        table.dataset,
                        table.table_name,
                    )
                    continue
                remaining.append(table)
        plan = CopyPlan(tables=remaining)

    if not plan.tables:
        LOGGER.info("Nothing left to copy.")
        return
    display_copy_plan(dag_name, plan)

    if not confirm_copy_plan(assume_yes):
        LOGGER.info("Copy aborted by user.")
        return

    job_log_table = ensure_job_log_table(
        client,
        environment.destination_project,
        job_log_config or JobLogConfig(),
    )
    deep_check_max_bytes = int(deep_check_max_gib * 1024**3)
    max_workers = max(1, min(parallelism, len(plan.tables)))
    LOGGER.info(
        "Copying %s table(s) with %s parallel worker(s) (%s -> %s)",
        len(plan.tables),
        max_workers,
        environment.source_project,
        environment.destination_project,
    )

    failed_tables: list[str] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(
                copy_table,
                client,
                environment,
                dag_name,
                table.dataset,
                table.table_name,
                table.source_location,
                table.destination_location,
                job_log_table,
                deep_check_max_bytes,
            ): f"{table.dataset}.{table.table_name}"
            for table in plan.tables
        }
        for future in as_completed(futures):
            table_label = futures[future]
            try:
                future.result()
            except Exception:
                LOGGER.exception(
                    "Failed to copy %s; continuing with remaining tables.",
                    table_label,
                )
                failed_tables.append(table_label)

    if failed_tables:
        raise RuntimeError(
            f"Copy failed for {len(failed_tables)} table(s): {', '.join(sorted(failed_tables))}"
        )
    LOGGER.info("All %s table(s) copied and checked.", len(plan.tables))


def get_running_copy_destinations(client: bigquery.Client) -> set[str]:
    """Return 'dataset.table' of destinations targeted by a still-running COPY job.

    Best effort: returns an empty set if the jobs cannot be listed.
    """

    running: set[str] = set()
    try:
        for job in client.list_jobs(state_filter="running", all_users=True):
            if str(getattr(job, "job_type", "")).upper() != "COPY":
                continue
            destination = getattr(job, "destination", None)
            if destination is not None:
                running.add(f"{destination.dataset_id}.{destination.table_id}")
    except Exception:
        LOGGER.warning("Could not list running copy jobs.", exc_info=True)
    return running


def verify_table(
    client: bigquery.Client,
    environment: EnvironmentConfig,
    source_dataset: str,
    table_name: str,
    source_location: str,
    destination_location: str,
    running_destinations: set[str],
    deep_check_max_bytes: int = 0,
) -> tuple[str, str]:
    """Check one table without copying. Returns (status, detail).

    Status is one of OK, RUNNING, MISSING, MISMATCH.
    """

    source_dataset_id = environment.source_dataset_id(source_dataset)
    destination_dataset_id = environment.destination_dataset_id(source_dataset)
    source_ref = bigquery.TableReference.from_string(
        f"{environment.source_project}.{source_dataset_id}.{table_name}"
    )
    destination_ref = bigquery.TableReference.from_string(
        f"{environment.destination_project}.{destination_dataset_id}.{table_name}"
    )

    if f"{destination_dataset_id}.{table_name}" in running_destinations:
        return "RUNNING", "copy job still running"

    try:
        destination_table = client.get_table(destination_ref)
    except NotFound:
        return "MISSING", "destination table does not exist"

    source_table = client.get_table(source_ref)
    try:
        check_copy_succeeded(
            client,
            source_ref,
            destination_ref,
            source_table,
            destination_table,
            source_location,
            destination_location,
            deep_check_max_bytes=deep_check_max_bytes,
        )
    except ValueError as exc:
        return "MISMATCH", str(exc)
    return "OK", f"{destination_table.num_rows:,} rows"


def verify_dag_tables(
    environment: EnvironmentConfig,
    dag_name: str,
    dag_copy_config: DagCopyConfig,
    parallelism: int = DEFAULT_COPY_PARALLELISM,
    deep_check_max_gib: float = 0,
) -> bool:
    """Read-only check of every table declared for a DAG. Returns True if all OK.

    Nothing is copied or written. Safe to run while copies are in progress.
    A MISMATCH can also come from the source growing since the copy started
    (e.g. a new daily partition): re-copy only if the gap is not explained.
    """

    if not dag_copy_config.has_tables:
        LOGGER.info("No tables to verify for this DAG.")
        return True

    client = bigquery.Client(project=environment.destination_project)
    plan = build_copy_plan(client, environment, dag_copy_config)
    running = get_running_copy_destinations(client)
    deep_check_max_bytes = int(deep_check_max_gib * 1024**3)
    max_workers = max(1, min(parallelism, len(plan.tables)))

    results: dict[str, tuple[str, str]] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(
                verify_table,
                client,
                environment,
                table.dataset,
                table.table_name,
                table.source_location,
                table.destination_location,
                running,
                deep_check_max_bytes,
            ): f"{table.dataset}.{table.table_name}"
            for table in plan.tables
        }
        for future in as_completed(futures):
            label = futures[future]
            try:
                results[label] = future.result()
            except Exception as exc:
                results[label] = ("ERROR", str(exc))

    print(f"\nVerification for DAG '{dag_name}' ({environment.destination_project}):")
    print(f"{'TABLE':<62} {'STATUS':<10} DETAIL")
    print("-" * 120)
    for label in sorted(results):
        status, detail = results[label]
        print(f"{label:<62} {status:<10} {detail}")
    print("-" * 120)
    counts = {
        status: sum(1 for s, _ in results.values() if s == status)
        for status in ("OK", "RUNNING", "MISSING", "MISMATCH", "ERROR")
    }
    print(
        ", ".join(f"{status}={count}" for status, count in counts.items() if count)
        + f" / {len(results)} table(s)\n"
    )
    return counts["OK"] == len(results)
