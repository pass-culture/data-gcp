"""Matching constants: LanceDB index, vector search and record linkage."""

import os

from src.common.constants import ENV_SHORT_NAME

# LanceDB index
MODEL_PATH = "metadata/vector"
LANCEDB_BATCH_SIZE = 5000
NUM_PARTITIONS = 1500 if ENV_SHORT_NAME == "prod" else 128
NUM_SUB_VECTORS = (
    16  # 128 dims / 16 sub-vectors = 8 dims per sub-vector (optimal PQ tradeoff)
)

# Vector search
DETAIL_COLUMNS = ["item_id"]
RETRIEVAL_FILTERS = ["edition", "offer_subcategory_id"]
SEMANTIC_RETRIEVAL_UPPER_BOUND = 0.1
N_PROBES = 5
REFINE_FACTOR = 10
BATCH_SIZE_RETRIEVAL = 10_000
# Cap concurrent LanceDB queries at 90% of available CPUs. Concurrency above the
# core count yields no throughput gain and leads to resource exhaustion.
SEMAPHORE_RETRIEVAL = max(1, int((os.cpu_count() or 1) * 0.9))

# Record linkage
METADATA_FEATURES = [
    "item_id",
    "performer",
    "offer_name",
    "offer_description",
    "oeuvre",
    "edition",
    "offer_subcategory_id",
]
MATCHING_FEATURES = {
    "product": {
        "oeuvre": {"method": "jarowinkler", "threshold": 0.90, "missing_value": 0},
    },
    "offer": {
        "oeuvre": {"method": "jarowinkler", "threshold": 0.95, "missing_value": 0},
    },
}
MATCHES_REQUIRED = 1

# Offer clustering
# Cluster ids are "item_cluster_o<anchor offer_id>", where the anchor is the
# oldest (smallest numeric offer_id) member of the cluster. The "o" keeps them
# distinct from the legacy positional ids "item_cluster_<N>".
CLUSTER_ID_PREFIX = "item_cluster_o"
OFFER_ID_PREFIX = "offer-"
