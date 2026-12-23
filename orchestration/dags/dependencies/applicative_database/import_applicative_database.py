from airflow.utils.log.secrets_masker import mask_secret
from common.access_gcp_secrets import access_secret_data
from common.config import (
    BIGQUERY_RAW_DATASET,
    DAG_FOLDER,
    GCP_PROJECT_ID,
)
from common.utils import get_tables_config_dict

RAW_SQL_PATH = "dependencies/applicative_database/sql/raw"
HISTORY_SQL_PATH = "dependencies/applicative_database/sql/history"

PARALLEL_TABLES = get_tables_config_dict(
    PATH=DAG_FOLDER + "/" + RAW_SQL_PATH + "/parallel",
    BQ_DATASET=BIGQUERY_RAW_DATASET,
)

# The IBAN never lands in BigQuery: only its country, bank and branch codes and a keyed hash.
# The pepper is a query parameter (not in the query text); without it the task fails.
IBAN_HASH_PEPPER = access_secret_data(GCP_PROJECT_ID, "iban-hash-pepper")
if IBAN_HASH_PEPPER:
    mask_secret(IBAN_HASH_PEPPER)
    PARALLEL_TABLES["bank_account"]["query_parameters"] = [
        {
            "name": "iban_hash_pepper",
            "parameterType": {"type": "STRING"},
            "parameterValue": {"value": IBAN_HASH_PEPPER},
        }
    ]
PARALLEL_TABLES["bank_account"]["bigquery_select"] = """
    * EXCEPT (iban),
    LEFT(iban, 2) AS iban_country_code,
    IF(LEFT(iban, 2) IN ('FR', 'MC'), SUBSTR(iban, 5, 5), NULL) AS iban_bank_code,
    IF(LEFT(iban, 2) IN ('FR', 'MC'), SUBSTR(iban, 10, 5), NULL) AS iban_branch_code,
    TO_HEX(SHA256(CONCAT(@iban_hash_pepper, iban))) AS iban_hash
"""

SEQUENTIAL_TABLES = get_tables_config_dict(
    PATH=DAG_FOLDER + "/" + RAW_SQL_PATH + "/sequential",
    BQ_DATASET=BIGQUERY_RAW_DATASET,
)

HISTORICAL_APPLICATIVE_TABLES = {
    "booking_history": {
        "sql": f"{HISTORY_SQL_PATH}/booking_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_booking_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "collective_booking_history": {
        "sql": f"{HISTORY_SQL_PATH}/collective_booking_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_collective_booking_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "collective_offer_history": {
        "sql": f"{HISTORY_SQL_PATH}/collective_offer_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_collective_offer_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "collective_offer_template_history": {
        "sql": f"{HISTORY_SQL_PATH}/collective_offer_template_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_collective_offer_template_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "collective_stock_history": {
        "sql": f"{HISTORY_SQL_PATH}/collective_stock_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_collective_stock_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "offerer_tag_history": {
        "sql": f"{HISTORY_SQL_PATH}/offerer_tag_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_offerer_tag_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "offerer_tag_mapping_history": {
        "sql": f"{HISTORY_SQL_PATH}/offerer_tag_mapping_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_offerer_tag_mapping_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "offerer_tag_category_mapping_history": {
        "sql": f"{HISTORY_SQL_PATH}/offerer_tag_category_mapping_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_offerer_tag_category_mapping_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "stock_history": {
        "sql": f"{HISTORY_SQL_PATH}/stock_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_stock_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "venue_history": {
        "sql": f"{HISTORY_SQL_PATH}/venue_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_venue_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
    "venue_criterion_history": {
        "sql": f"{HISTORY_SQL_PATH}/venue_criterion_history.sql",
        "destination_dataset": "{{ bigquery_history_dataset }}",
        "destination_table": "applicative_database_venue_criterion_history${{ yyyymmdd(yesterday()) }}",
        "time_partitioning": {"field": "partition_date"},
        "clustering_fields": {"fields": ["partition_date"]},
    },
}
