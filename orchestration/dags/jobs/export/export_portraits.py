"""Export the Portraits de territoire JSON files of the institutional site.

Manual DAG: reads the export_institutional_{env} tables (dbt tag portraits,
rebuilt every day by dbt_run_dag for the month before the run), builds and
validates the files (dependencies/export_portraits), then writes them to GCS:

    gs://<bucket>/observatoire/portraits/<period>/...

dev and stg only for now: the front team builds the site on these files. The
target bucket is a param until the infra bucket of the site is created; by
default the files go to the data export bucket of the environment.
"""

import datetime

from airflow import DAG
from airflow.models import Param
from airflow.operators.python import PythonOperator
from common.callback import on_failure_base_callback
from common.config import (
    DAG_TAGS,
    DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
)

DAG_NAME = "export_portraits"
DATASET = f"export_institutional_{ENV_SHORT_NAME}"
# Buckets of the site, to fill in when infra has created them.
SITE_BUCKETS = {"dev": None, "stg": None, "prod": None}
DEFAULT_BUCKET = SITE_BUCKETS.get(ENV_SHORT_NAME) or DE_BIGQUERY_DATA_EXPORT_BUCKET_NAME
ALLOWED_ENVS = ("dev", "stg")


def _export(last_month: str, bucket: str, prefix: str, codes: str, **_) -> None:
    from dependencies.export_portraits.export import export

    if ENV_SHORT_NAME not in ALLOWED_ENVS:
        raise RuntimeError(
            f"export_portraits runs on {ALLOWED_ENVS} only until the site "
            "contract is validated"
        )
    files = export(
        project=GCP_PROJECT_ID,
        dataset=DATASET,
        last_month=last_month,
        bucket=bucket,
        prefix=prefix,
        codes=codes.split() or None,
    )
    print(f"{len(files)} files written to gs://{bucket}/{prefix}")


default_dag_args = {
    "start_date": datetime.datetime(2026, 12, 1),
    "retries": 0,
    "project_id": GCP_PROJECT_ID,
    "on_failure_callback": on_failure_base_callback,
}

with DAG(
    DAG_NAME,
    default_args=default_dag_args,
    description="Export the Portraits de territoire JSON files to GCS",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=datetime.timedelta(minutes=30),
    tags=[DAG_TAGS.DE.value],
    params={
        "last_month": Param(
            default="",
            type="string",
            pattern="^([0-9]{4}-[0-9]{2})?$",
            description="YYYY-MM, empty for the month before the run date",
        ),
        "bucket": Param(default=DEFAULT_BUCKET, type="string"),
        "prefix": Param(default="observatoire/portraits", type="string"),
        "codes": Param(
            default="",
            type="string",
            description="Space separated pages (FR R84 D69), empty for all",
        ),
    },
) as dag:
    PythonOperator(
        task_id="export_portraits",
        python_callable=_export,
        op_kwargs={
            "last_month": (
                "{{ params.last_month or "
                "macros.ds_format(macros.ds_add(ds[:8] ~ '01', -1), "
                "'%Y-%m-%d', '%Y-%m') }}"
            ),
            "bucket": "{{ params.bucket }}",
            "prefix": "{{ params.prefix }}",
            "codes": "{{ params.codes }}",
        },
    )
