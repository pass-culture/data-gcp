import os
from datetime import datetime

## GCP CONSTANTS
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "passculture-data-ehp")
ENV_SHORT_NAME = os.environ.get("ENV_SHORT_NAME", "dev")

## MLflow Constants
SA_ACCOUNT = f"algo-training-{ENV_SHORT_NAME}@{GCP_PROJECT_ID}.iam.gserviceaccount.com"
MLFLOW_URI = (
    "https://mlflow.passculture.team/"
    if ENV_SHORT_NAME == "prod"
    else "https://mlflow.staging.passculture.team/"
)
EXPERIMENT_NAME = f"item_linkage_v2.0_{ENV_SHORT_NAME}"
RUN_NAME = f"run_{datetime.today().strftime('%Y-%m-%d')}"
MLFLOW_RUN_ID_FILENAME = "mlflow_run_id"


## Item Linkage Constants
DETAIL_COLUMNS = ["item_id"]
SYNCHRO_SUBCATEGORIES = [
    "SUPPORT_PHYSIQUE_MUSIQUE_VINYLE",
    "LIVRE_PAPIER",
    "SUPPORT_PHYSIQUE_MUSIQUE_CD",
    "SEANCE_CINE",
]
METADATA_FEATURES = [
    "item_id",
    "performer",
    "offer_name",
    "offer_description",
    "oeuvre",
    "edition",
    "offer_subcategory_id",
]
EVALUATION_FEATURES = ["item_id", "offer_subcategory_id", "booking_count"]
RETRIEVAL_FILTERS = ["edition", "offer_subcategory_id"]
BATCH_SIZE_RETRIEVAL = 10_000
# Cap concurrent LanceDB queries at 90% of available CPUs. Concurrency above the
# core count yields no throughput gain and leads to resource exhaustion.
SEMAPHORE_RETRIEVAL = max(1, int((os.cpu_count() or 1) * 0.9))
MODEL_TYPE = {
    "n_dim": 128,
    "type": "semantic",
}
PARQUET_BATCH_SIZE = 100_000
LANCEDB_BATCH_SIZE = 5000
NUM_PARTITIONS = 1500 if ENV_SHORT_NAME == "prod" else 128
NUM_SUB_VECTORS = (
    16  # 128 dims / 16 sub-vectors = 8 dims per sub-vector (optimal PQ tradeoff)
)
MODEL_PATH = "metadata/vector"
SEMANTIC_RETRIEVAL_UPPER_BOUND = 0.1
LOGGING_INTERVAL = 50_000  # Interval for logging progress

N_PROBES = 5
REFINE_FACTOR = 10

MATCHING_FEATURES = {
    "product": {
        "oeuvre": {"method": "jarowinkler", "threshold": 0.90, "missing_value": 0},
    },
    "offer": {
        "oeuvre": {"method": "jarowinkler", "threshold": 0.95, "missing_value": 0},
    },
}
MATCHES_REQUIRED = 1
UNKNOWN_PERFORMER = "unkn"
UNKNOWN_NAME = "no_name"
UNKNOWN_DESCRIPTION = "no_des"
INITIAL_LINK_ID = "NC"
# Cluster ids are "item_cluster_o<anchor offer_id>", where the anchor is the
# oldest (smallest numeric offer_id) member of the cluster. The "o" keeps them
# distinct from the legacy positional ids "item_cluster_<N>".
CLUSTER_ID_PREFIX = "item_cluster_o"
OFFER_ID_PREFIX = "offer-"
PRODUCT_ID_PREFIX = "product-"
# Candidates column: the item_id the offer had before this run (product-*,
# item_cluster_*, offer-*), from global_offer. Used by the product tie-break.
PREVIOUS_ITEM_ID_COLUMN = "previous_item_id"
MODELS_RESULTS_TABLE_NAME = "mlflow_training_results"
