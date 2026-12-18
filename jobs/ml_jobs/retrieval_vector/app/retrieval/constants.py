from enum import StrEnum
from typing import List

DEFAULT_COLUMNS: List[str] = ["item_id"]
DEFAULT_DETAIL_COLUMNS: List[str] = [
    "is_geolocated",
    "booking_number",
    "booking_number_last_7_days",
    "booking_number_last_14_days",
    "booking_number_last_28_days",
    "booking_number_desc",
    "semantic_emb_mean",
    "stock_price",
    "offer_creation_date",
    "stock_beginning_date",
    "category",
    "subcategory_id",
    "search_group_name",
    "gtl_id",
    "gtl_l1",
    "gtl_l2",
    "gtl_l3",
    "gtl_l4",
    "total_offers",
    "example_offer_id",
    "example_venue_id",
    "example_offer_name",
    "example_venue_latitude",
    "example_venue_longitude",
]

SIMILARITY_USER_ITEM_COLUMN_NAME: str = "_user_item_dot_similarity"
SIMILARITY_ITEM_ITEM_COLUMN_NAME: str = "_item_item_dot_similarity"
SEARCH_TYPE_COLUMN_NAME: str = "_search_type"
DISTANCE_COLUMN_NAME: str = "_distance"
USER_DISTANCE_COLUMN_NAME: str = "_user_distance"
SCORE_COLUMN_NAME: str = "_score"

OUTPUT_METRIC_COLUMNS: List[str] = [
    DISTANCE_COLUMN_NAME,
    USER_DISTANCE_COLUMN_NAME,
    SIMILARITY_ITEM_ITEM_COLUMN_NAME,
    SIMILARITY_USER_ITEM_COLUMN_NAME,
    SEARCH_TYPE_COLUMN_NAME,
]
DEFAULT_ITEM_DOCS_PATH: str = "./metadata/item.docs"
DEFAULT_USER_DOCS_PATH: str = "./metadata/user.docs"
DEFAULT_LANCE_DB_URI: str = "./metadata/vector"

# --- Semantic retrieval  ---------------------------------------------
SEMANTIC_BASE_COLUMNS: List[str] = ["item_id"]
# The semantic LanceDB table (built by the `semantic_db_creation` job from the
# `create_semantic_db` DAG's BigQuery export) does not carry `gtl_l1` /
# `gtl_l2`: only `gtl_id`, `gtl_l3` and `gtl_l4` are exported for this flavor
# (unlike the two_tower / graph retrievals), so they are excluded here to
# avoid a LanceDB "No field named gtl_l1/gtl_l2" error.
SEMANTIC_DETAIL_COLUMNS: List[str] = [
    "item_name",
    "item_description",
    *(col for col in DEFAULT_DETAIL_COLUMNS if col not in ("gtl_l1", "gtl_l2")),
]
# `_distance` is set by vector search, `_score` by full-text search.
SEMANTIC_OUTPUT_METRIC_COLUMNS: List[str] = [
    DISTANCE_COLUMN_NAME,
    SCORE_COLUMN_NAME,
    SEARCH_TYPE_COLUMN_NAME,
]


class EmbeddingModelTypes(StrEnum):
    TWO_TOWER = "two_tower"
    METADATA_GRAPH = "metadata_graph"
    SEMANTIC = "semantic"
