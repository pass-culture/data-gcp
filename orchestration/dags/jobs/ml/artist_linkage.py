import os
from datetime import datetime

from airflow import DAG
from airflow.models import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.utils.task_group import TaskGroup
from common import macros
from common.callback import on_failure_vm_callback
from common.config import (
    BIGQUERY_ML_LINKAGE_DATASET,
    BIGQUERY_ML_METADATA_DATASET,
    BIGQUERY_ML_PREPROCESSING_DATASET,
    BIGQUERY_RAW_DATASET,
    DAG_FOLDER,
    DAG_TAGS,
    DE_DATALAKE_BUCKET_NAME,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
    ML_BUCKET_TEMP,
)
from common.operators.bigquery import BigQueryInsertJobOperator
from common.operators.gce import (
    DeleteGCEOperator,
    InstallDependenciesOperator,
    SSHGCEOperator,
    StartGCEOperator,
)
from common.utils import get_airflow_schedule

from jobs.crons import SCHEDULE_DICT

DEFAULT_REGION = "europe-west1"
GCE_INSTANCE = f"artist-linkage-{ENV_SHORT_NAME}"
BASE_DIR = "data-gcp/jobs/ml_jobs/artist"
DAG_NAME = "artist_linkage"
DAG_VERSION = "2.0"
SUMMARIZE_BIOGRAPHY_OPTIONS = {
    "dev": "--number-of-biographies-to-summarize 20",
    "stg": "--number-of-biographies-to-summarize 100",
    "prod": "",
}

# GCS Paths / Filenames
GCS_FOLDER_PATH = f"artist_linkage_{ENV_SHORT_NAME}/{{{{ ds_nodash }}}}"
STORAGE_BASE_PATH = f"gs://{ML_BUCKET_TEMP}/{GCS_FOLDER_PATH}"
WIKIDATA_STORAGE_BASE_PATH = f"gs://{DE_DATALAKE_BUCKET_NAME}/dump_wikidata"
WIKIDATA_EXTRACTION_GCS_FILENAME = "wikidata_extraction.parquet"
PRODUCTS_TO_LINK_GCS_FILENAME = "products_to_link.parquet"
APPLICATIVE_ARTISTS_GCS_FILENAME = "applicative_database_artist.parquet"
APPLICATIVE_ARTIST_MUSIC_PLATFORM_GCS_FILENAME = (
    "applicative_database_artist_music_platform.parquet"
)
APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME = (
    "applicative_database_product_artist_link.parquet"
)
ML_METADATA_ARTIST_SCORE_GCS_FILENAME = "ml_metadata_artist_score.parquet"
ML_METADATA_PRODUCT_STATS_GCS_FILENAME = "ml_metadata_product_stats.parquet"
DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME = "delta_product_artist_link.parquet"
DELTA_ARTISTS_GCS_FILENAME_01 = "01_delta_artist.parquet"
DELTA_ARTISTS_WITH_METADATA_GCS_FILENAME_02 = "02_delta_artist_with_metadata.parquet"
DELTA_ARTISTS_WITH_MEDIATION_UUID_GCS_FILENAME_03 = (
    "03_delta_artist_with_mediation_uuid.parquet"
)
DELTA_ARTISTS_WITH_WIKIPEDIA_PAGE_CONTENT_GCS_FILENAME_04 = (
    "04_delta_artist_with_wikipedia_page_content.parquet"
)
DELTA_ARTISTS_WITH_BIOGRAPHY_GCS_FILENAME_05 = "05_delta_artist_with_biography.parquet"


# BQ Tables
PRODUCT_TO_LINK_TABLE = "product_to_link"
TABLES_TO_IMPORT_TO_GCS = [
    {
        "dataset_id": BIGQUERY_RAW_DATASET,
        "table_id": "applicative_database_artist",
        "filename": APPLICATIVE_ARTISTS_GCS_FILENAME,
    },
    {
        "dataset_id": BIGQUERY_RAW_DATASET,
        "table_id": "applicative_database_artist_music_platform",
        "filename": APPLICATIVE_ARTIST_MUSIC_PLATFORM_GCS_FILENAME,
    },
    {
        "dataset_id": BIGQUERY_RAW_DATASET,
        "table_id": "applicative_database_product_artist_link",
        "filename": APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME,
    },
    {
        "dataset_id": BIGQUERY_ML_LINKAGE_DATASET,
        "table_id": PRODUCT_TO_LINK_TABLE,
        "filename": PRODUCTS_TO_LINK_GCS_FILENAME,
    },
    {
        "dataset_id": BIGQUERY_ML_METADATA_DATASET,
        "table_id": "artist_score",
        "filename": ML_METADATA_ARTIST_SCORE_GCS_FILENAME,
    },
    {
        "dataset_id": BIGQUERY_ML_METADATA_DATASET,
        "table_id": "product_stats",
        "filename": ML_METADATA_PRODUCT_STATS_GCS_FILENAME,
    },
]
GCS_TO_DELTA_TABLES = [
    {
        "dataset_id": BIGQUERY_ML_PREPROCESSING_DATASET,
        "table_id": "delta_artist",
        "filename": DELTA_ARTISTS_WITH_BIOGRAPHY_GCS_FILENAME_05,
    },
    {
        "dataset_id": BIGQUERY_ML_PREPROCESSING_DATASET,
        "table_id": "delta_product_artist_link",
        "filename": DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME,
    },
]

# Flow names
INCREMENTAL_FLOW = "incremental_flow"
REFRESH_METADATA_FLOW = "refresh_metadata_flow"
DEDUPLICATION_FLOW = "deduplication_flow"
REMEDIATION_FLOW = "remediation_flow"

# DAG Documentation
DAG_MD_DOC = """
# Artist Linkage DAG

This DAG links products to artists using clustering algorithms and enriches artist data with Wikidata metadata.

## Four Execution Flows

The DAG supports 4 different execution modes, controlled by the `linkage_mode` parameter:

### 1. Incremental Flow (`incremental`)
Updates the existing artist database with new products only.

**Steps:**
- Links new products to existing artists or creates new artist entries
- Enriches delta artist data with Wikimedia Commons licenses
- Loads delta tables (delta_artist, delta_product_artist_link) into BigQuery

**Use case:** Regular updates to link newly added products to the artist database.

### 2. Refresh Metadata Flow (`metadata_refresh`)
Refreshes Wikidata metadata for existing artists without relinking products.

**Steps:**
- Retrieves updated Wikidata information for existing artists
- Enriches delta artist data with updated Wikimedia Commons licenses
- Loads delta tables with refreshed metadata into BigQuery

**Use case:** Periodic updates to keep artist metadata (descriptions, images, etc.) up to date without reprocessing product links.

### 3. Deduplication Flow (`deduplication`)
Identifies and merges duplicate artist entries based on namesake analysis and product similarities.

**Steps:**
- Identifies artists with identical names (namesakes).
- Generates embeddings for product offer names associated with these artists.
- Compares product embeddings to find matches between namesake artists.
- Merges artists if enough product similarities are found.
- Updates artist and product-artist link tables in BigQuery.

**Use case:** Cleaning up the artist database by merging duplicate entries created by distinct providers or data errors.

### 4. Remediation Flow (`remediation`)
Re-evaluates every existing product-artist link against the current artist names of the products.

**Steps:**
- Removes links whose artist is no longer named on the product (name, order-insensitive name or Wikidata alias)
- Links product artist names not covered by an existing link to existing or new artists
- Drops no-op changes (links removed then re-added to the same artist, already existing links)
- Temporarily keeps Wikidata artist links that would be replaced by a compatible non-Wikidata artist
- Then follows the same enrichment / LLM summarization / loading steps as the incremental flow

**Use case:** One-off correction of existing links after a change of product artist sources (e.g. Titelive contributors for books).

## LLM Summarization

After the incremental, remediation or metadata refresh flow, the DAG always runs the LLM summarization pipeline:
- Fetches Wikipedia page content for artists that don't yet have a biography (incremental skip logic).
- Summarizes the content with an LLM to generate artist biographies.
- Merges new biographies with existing ones, preserving previously generated biographies.

The `llm_summarization_from_scratch` parameter (default: `False`) can be set to `True` to force re-fetching
Wikipedia content and re-summarizing all artists, ignoring existing biographies.
"""


def _choose_linkage(**context):
    if context["params"]["linkage_mode"] == "metadata_refresh":
        return REFRESH_METADATA_FLOW
    elif context["params"]["linkage_mode"] == "deduplication":
        return DEDUPLICATION_FLOW
    elif context["params"]["linkage_mode"] == "remediation":
        return REMEDIATION_FLOW
    return INCREMENTAL_FLOW


default_args = {
    "start_date": datetime(2024, 7, 16),
    "on_failure_callback": on_failure_vm_callback,
    "retries": 5,
}
with DAG(
    DAG_NAME,
    default_args=default_args,
    description="Link artists via clustering",
    schedule=get_airflow_schedule(SCHEDULE_DICT[DAG_NAME]),
    catchup=False,
    user_defined_macros=macros.default,
    template_searchpath=DAG_FOLDER,
    tags=[DAG_TAGS.DS.value, DAG_TAGS.VM.value],
    doc_md=DAG_MD_DOC,
    params={
        "branch": Param(
            default="production" if ENV_SHORT_NAME == "prod" else "master",
            type="string",
        ),
        "instance_type": Param(
            default="n1-standard-2" if ENV_SHORT_NAME == "dev" else "n1-standard-8",
            type="string",
        ),
        "linkage_mode": Param(
            default="incremental",
            enum=["incremental", "metadata_refresh", "deduplication", "remediation"],
            type="string",
        ),
        "llm_summarization_from_scratch": Param(default=False, type="boolean"),
    },
) as dag:
    with TaskGroup("dag_init") as dag_init:
        logging_task = PythonOperator(
            task_id="logging_task",
            python_callable=lambda: print(
                f"Task executed for branch : {dag.params.get('branch')} and instance : {dag.params.get('instance_type')} on env : {ENV_SHORT_NAME}"
            ),
            dag=dag,
        )

    with TaskGroup("vm_init") as vm_init:
        gce_instance_start = StartGCEOperator(
            task_id="gce_start_task",
            instance_name=GCE_INSTANCE,
            instance_type="{{ params.instance_type }}",
            gpu_count="{{ 1 if params.linkage_mode == 'deduplication' else 0 }}",
            gpu_type="nvidia-tesla-t4",
            preemptible=False,
            labels={"job_type": "long_ml", "dag_name": DAG_NAME},
        )
        fetch_install_code = InstallDependenciesOperator(
            task_id="fetch_install_code",
            instance_name=GCE_INSTANCE,
            branch="{{ params.branch }}",
            python_version="3.11",
            base_dir=BASE_DIR,
            extras=["similarity", "linkage"],
            retries=2,
        )
        gce_instance_start >> fetch_install_code

    join_before_stop = EmptyOperator(
        task_id="join_before_stop",
        trigger_rule="none_failed_min_one_success",
    )

    gce_instance_stop = DeleteGCEOperator(
        task_id="gce_stop_task", instance_name=GCE_INSTANCE, trigger_rule="none_failed"
    )

    choose_linkage = BranchPythonOperator(
        task_id="choose_path",
        python_callable=_choose_linkage,
        dag=dag,
    )

    #####################################################################################################
    #                                          Import Data Task                                         #
    #####################################################################################################

    with TaskGroup(
        "import_data",
    ) as import_data:
        for table_data in TABLES_TO_IMPORT_TO_GCS:
            BigQueryInsertJobOperator(
                project_id=GCP_PROJECT_ID,
                task_id=f"import_{table_data['table_id']}_to_bucket",
                configuration={
                    "extract": {
                        "sourceTable": {
                            "projectId": GCP_PROJECT_ID,
                            "datasetId": table_data["dataset_id"],
                            "tableId": table_data["table_id"],
                        },
                        "compression": None,
                        "destinationUris": os.path.join(
                            STORAGE_BASE_PATH, table_data["filename"]
                        ),
                        "destinationFormat": "PARQUET",
                    }
                },
                dag=dag,
            )

    #####################################################################################################
    #                                        Deduplication Flow                                         #
    #####################################################################################################

    deduplication_flow = EmptyOperator(task_id=DEDUPLICATION_FLOW)

    embed_offer_names_on_namesakes = SSHGCEOperator(
        task_id="embed_offer_names_on_namesakes",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py linkage embed-offer-names \
            --applicative-product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME)} \
            --product-stats-filepath {os.path.join(STORAGE_BASE_PATH, ML_METADATA_PRODUCT_STATS_GCS_FILENAME)} \
            --artist-score-filepath {os.path.join(STORAGE_BASE_PATH, ML_METADATA_ARTIST_SCORE_GCS_FILENAME)} \
            --output-product-embeddings-filepath {os.path.join(STORAGE_BASE_PATH, "product_embeddings.parquet")}
            """,
    )

    deduplicate_artists = SSHGCEOperator(
        task_id="deduplicate_artists",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py linkage deduplicate \
            --applicative-artist-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTISTS_GCS_FILENAME)} \
            --applicative-product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME)} \
            --product-embeddings-filepath {os.path.join(STORAGE_BASE_PATH, "product_embeddings.parquet")} \
            --artist-score-filepath {os.path.join(STORAGE_BASE_PATH, ML_METADATA_ARTIST_SCORE_GCS_FILENAME)} \
            --output-delta-artist-filepath {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_BIOGRAPHY_GCS_FILENAME_05)} \
            --output-delta-product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME)}
            """,
    )

    #####################################################################################################
    #                                      Incremental Update Flow                                      #
    #####################################################################################################
    incremental_flow = EmptyOperator(task_id=INCREMENTAL_FLOW)

    link_new_products_to_artists = SSHGCEOperator(
        task_id="link_new_products_to_artists",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py linkage link-new-products \
            --artist-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTISTS_GCS_FILENAME)} \
            --artist-music-platform-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTIST_MUSIC_PLATFORM_GCS_FILENAME)} \
            --product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME)} \
            --product-filepath {os.path.join(STORAGE_BASE_PATH, PRODUCTS_TO_LINK_GCS_FILENAME)} \
            --wiki-base-path {WIKIDATA_STORAGE_BASE_PATH} \
            --wiki-file-name {WIKIDATA_EXTRACTION_GCS_FILENAME} \
            --output-delta-artist-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_GCS_FILENAME_01)} \
            --output-delta-product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME)}
            """,
    )

    #####################################################################################################
    #                                         Remediation Flow                                          #
    #####################################################################################################
    remediation_flow = EmptyOperator(task_id=REMEDIATION_FLOW)

    remediate_product_artist_links = SSHGCEOperator(
        task_id="remediate_product_artist_links",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py linkage remediate-product-links \
            --artist-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTISTS_GCS_FILENAME)} \
            --artist-music-platform-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTIST_MUSIC_PLATFORM_GCS_FILENAME)} \
            --product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME)} \
            --product-filepath {os.path.join(STORAGE_BASE_PATH, PRODUCTS_TO_LINK_GCS_FILENAME)} \
            --wiki-base-path {WIKIDATA_STORAGE_BASE_PATH} \
            --wiki-file-name {WIKIDATA_EXTRACTION_GCS_FILENAME} \
            --output-delta-artist-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_GCS_FILENAME_01)} \
            --output-delta-product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME)}
            """,
    )

    #####################################################################################################
    #                                      Refresh Metadatas Flow                                       #
    #####################################################################################################
    refresh_metadata_flow = EmptyOperator(task_id=REFRESH_METADATA_FLOW)

    refresh_artist_metadatas = SSHGCEOperator(
        task_id="refresh_artist_metadatas",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py linkage refresh-metadata \
            --artist-file-path {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTISTS_GCS_FILENAME)} \
            --artist-music-platform-file-path {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTIST_MUSIC_PLATFORM_GCS_FILENAME)} \
            --product-artist-link-filepath {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_PRODUCT_ARTIST_LINK_GCS_FILENAME)} \
            --product-filepath {os.path.join(STORAGE_BASE_PATH, PRODUCTS_TO_LINK_GCS_FILENAME)} \
            --wiki-base-path {WIKIDATA_STORAGE_BASE_PATH} \
            --wiki-file-name {WIKIDATA_EXTRACTION_GCS_FILENAME} \
            --output-delta-artist-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_GCS_FILENAME_01)} \
            --output-delta-product-artist-link-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_PRODUCT_ARTIST_LINK_GCS_FILENAME)}
            """,
    )

    #####################################################################################################
    #                  Common Incremental + Refresh Metadata + LLM Summarization Flow                   #
    #####################################################################################################

    get_wikimedia_commons_license = SSHGCEOperator(
        task_id="get_wikimedia_commons_license",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        trigger_rule="none_failed_min_one_success",
        command=f"""
             uv run python main.py similarity get-wikimedia-license \
            --artists-matched-on-wikidata {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_GCS_FILENAME_01)} \
            --output-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_METADATA_GCS_FILENAME_02)}
            """,
    )

    transfer_wikimedia_images_to_gcs = SSHGCEOperator(
        task_id="transfer_wikimedia_images_to_gcs",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        trigger_rule="none_failed_min_one_success",
        command=f"""
             uv run python main.py similarity transfer-images \
            --artists-matched-on-wikidata {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_METADATA_GCS_FILENAME_02)} \
            --output-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_MEDIATION_UUID_GCS_FILENAME_03)}
            """,
    )

    get_wikipedia_page_content = SSHGCEOperator(
        task_id="get_wikipedia_page_content",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        trigger_rule="none_failed_min_one_success",
        command="uv run python main.py similarity get-wikipedia-content "
        f"--applicative-artist-file-path {os.path.join(STORAGE_BASE_PATH, APPLICATIVE_ARTISTS_GCS_FILENAME)} "
        f"--artists-matched-on-wikidata {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_MEDIATION_UUID_GCS_FILENAME_03)} "
        f"--output-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_WIKIPEDIA_PAGE_CONTENT_GCS_FILENAME_04)} "
        "{%- if params['llm_summarization_from_scratch'] %} --extract-all-from-scratch{%- endif %}",
    )

    summarize_biographies_with_llm = SSHGCEOperator(
        task_id="summarize_biographies_with_llm",
        instance_name=GCE_INSTANCE,
        base_dir=BASE_DIR,
        command=f"""
             uv run python main.py similarity summarize-biographies \
            --artists-with-wikipedia-content {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_WIKIPEDIA_PAGE_CONTENT_GCS_FILENAME_04)} \
            --output-file-path {os.path.join(STORAGE_BASE_PATH, DELTA_ARTISTS_WITH_BIOGRAPHY_GCS_FILENAME_05)} \
            {SUMMARIZE_BIOGRAPHY_OPTIONS[ENV_SHORT_NAME]}
            """,
    )

    #####################################################################################################
    #                                     Load Data into BigQuery                                       #
    #####################################################################################################

    with TaskGroup(
        "load_delta_artist_data_into_tables",
        default_args={"trigger_rule": "none_failed_min_one_success"},
    ) as load_delta_artist_data_into_tables:
        for table_data in GCS_TO_DELTA_TABLES:
            GCSToBigQueryOperator(
                task_id=f"load_data_into_{table_data['table_id']}_table",
                project_id=GCP_PROJECT_ID,
                bucket=ML_BUCKET_TEMP,
                source_objects=os.path.join(GCS_FOLDER_PATH, table_data["filename"]),
                destination_project_dataset_table=f"{BIGQUERY_ML_PREPROCESSING_DATASET}.{table_data['table_id']}",
                source_format="PARQUET",
                write_disposition="WRITE_TRUNCATE",
                autodetect=True,
            )

    #####################################################################################################
    #                                        DAG Dependencies                                           #
    #####################################################################################################

    # Common tasks
    (
        dag_init
        >> vm_init
        >> import_data
        >> choose_linkage
        >> [
            incremental_flow,
            refresh_metadata_flow,
            deduplication_flow,
            remediation_flow,
        ]
    )

    # Deduplication Flow
    (
        deduplication_flow
        >> embed_offer_names_on_namesakes
        >> deduplicate_artists
        >> load_delta_artist_data_into_tables
    )

    # Incremental Update Flow
    (incremental_flow >> link_new_products_to_artists >> get_wikimedia_commons_license)

    # Remediation Flow
    (
        remediation_flow
        >> remediate_product_artist_links
        >> get_wikimedia_commons_license
    )

    # Refresh Metadata Flow
    (refresh_metadata_flow >> refresh_artist_metadatas >> get_wikimedia_commons_license)

    # LLM Summarization
    (
        get_wikimedia_commons_license
        >> transfer_wikimedia_images_to_gcs
        >> get_wikipedia_page_content
        >> summarize_biographies_with_llm
        >> load_delta_artist_data_into_tables
    )

    # Common end tasks
    (load_delta_artist_data_into_tables >> join_before_stop >> gce_instance_stop)
