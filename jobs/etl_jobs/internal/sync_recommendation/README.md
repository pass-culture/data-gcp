# Sync Recommendation Tables

This job is used to sync the recommendation tables between BigQuery and Cloud SQL.

We use DuckDB to handle the processing between GCS and CloudSQL directly in memory.

## How to install and run the job

```bash
uv sync
```

## BigQuery to Cloud SQL

1. Export the data from BigQuery to GCS

    ```bash
    python bq_to_sql.py bq-to-gcs \
        --table-name user_statistics \
        --bucket-path gs://data-bucket-dev/export/bigquery_to_cloudsql_recommendation_tables/20240414_100000/ \
        --date 20240414
    ```

2. Import the data from GCS to Cloud SQL

    ```bash
    python bq_to_sql.py gcs-to-cloudsql \
        --table-name user_statistics \
        --bucket-path gs://data-bucket-dev/export/bigquery_to_cloudsql_recommendation_tables/20240414_100000/ \
        --date 20240414
    ```

3. Refresh the materialized view in Cloud SQL

    ```bash
    python bq_to_sql.py materialize-cloudsql \
        --view-name user_statistics
    ```

## MAB user features (opt-in, dev/stg only)

`mab_feature_sync.py` is independent of the existing table registry and schedules.
The `mab_candidate_pipeline` DAG is manual, staging-only and requires explicit
confirmation. Alternatively, after a successful opt-in dbt build, an operator
can explicitly run:

```bash
python mab_feature_sync.py --bucket-path gs://BUCKET/DEDICATED_PREFIX --date 2026-12-30 --warn-embedding-age-days 90
```

Set `ENV_SHORT_NAME` (`dev` or `stg`) and `GCP_PROJECT_ID` as for the existing
job. The date must match every source row's UTC `feature_as_of_timestamp`. The
operator-chosen age threshold only controls freshness warnings; it never
excludes vectors. The job logs the source train-date range and undated counts.
The job reads `ml_feat_<env>.mab_user_features`, snapshots it in
`tmp_<env>`, and exports uniquely named Parquet shards to the supplied prefix.
It validates the schema, cutoff, keys, feature statuses and export row count
before atomically replacing rows in the dedicated `public.mab_user_features`
table. Failed imports leave the previous snapshot visible. Existing tables
without this job's ownership marker are never modified. The job rejects older
snapshots; null arrays are restored from feature statuses, and diversity is JSONB.

The GCS export shards are retained: configure a lifecycle policy for this
dedicated prefix. Ensure the job identity can create and delete the BigQuery
snapshot and create GCS objects; grant API readers access to the dedicated
PostgreSQL table separately. The candidate dbt model and its JSON/array contract
remain opt-in and require API agreement, source completeness and freshness
validation before scheduling or serving. This command does not schedule a job
or run dbt. No age-based embedding exclusion is applied.

Run focused tests from the job directory with `PYTHONPATH=. uv run pytest tests`.
Set `MAB_TEST_POSTGRES_DSN` only to an **isolated disposable local database** to
exercise atomic publication; those tests create and drop `public.mab_user_features`.
