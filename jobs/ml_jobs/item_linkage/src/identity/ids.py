"""Item identity: how an item_id is chosen (cluster anchors, product tie-break)."""

import pandas as pd
from loguru import logger

from src.constants import (
    CLUSTER_ID_PREFIX,
    OFFER_ID_PREFIX,
    PREVIOUS_ITEM_ID_COLUMN,
    PRODUCT_ID_PREFIX,
)


def numeric_id_sort_key(item_id: str, prefix: str) -> tuple[int, int, str]:
    """Order "<prefix><n>" ids by their numeric part (oldest first).

    Numeric "<prefix><n>" ids always sort before any other id, and are compared
    as integers ("offer-9" < "offer-10"). Unexpected ids fall back to string
    order so the result stays deterministic instead of failing.

    >>> numeric_id_sort_key("offer-9", "offer-") < numeric_id_sort_key("offer-10", "offer-")
    True
    >>> numeric_id_sort_key("product-99", "product-")
    (0, 99, '')
    >>> numeric_id_sort_key("link-abc", "product-")
    (1, 0, 'link-abc')
    """
    raw_id = str(item_id).removeprefix(prefix)
    if raw_id.isdecimal():
        return (0, int(raw_id), "")
    return (1, 0, str(item_id))


def _anchor_sort_key(item_id: str) -> tuple[int, int, str]:
    """Order offer item ids by numeric offer_id (oldest first)."""
    return numeric_id_sort_key(item_id, OFFER_ID_PREFIX)


def assign_cluster_id(component: set[str]) -> str:
    """Return a deterministic cluster id anchored on the cluster's oldest offer.

    The id only depends on the smallest offer_id of the cluster, so it is kept
    across runs when newer offers join, the older anchor wins when clusters merge,
    and the part holding the anchor keeps it when a cluster splits.
    """
    anchor = min(component, key=_anchor_sort_key)
    cluster_id = f"{CLUSTER_ID_PREFIX}{str(anchor).removeprefix(OFFER_ID_PREFIX)}"
    if _anchor_sort_key(anchor)[0] != 0:
        # Upstream SQL always yields "offer-<n>" ids: reaching this means the input
        # contract changed, and fallback ids may collide (e.g. "offer-abc" / "abc").
        logger.warning(
            f"Cluster without numeric offer id, anchored on {anchor!r} -> {cluster_id}"
        )
    return cluster_id


def assign_cluster_ids(clusters: pd.DataFrame, group_column: str) -> pd.DataFrame:
    """Replace each cluster's group label with its id (assign_cluster_id of its members), in new_item_id.

    >>> clusters = pd.DataFrame({"item_id_candidate": ["offer-7", "offer-3"], "component": [0, 0]})
    >>> assign_cluster_ids(clusters, "component")["new_item_id"].tolist()
    ['item_cluster_o3', 'item_cluster_o3']
    """
    members = clusters.groupby(group_column)["item_id_candidate"].agg(set)
    cluster_ids = members.map(assign_cluster_id)
    position = clusters.columns.get_loc(group_column)
    new_item_id = clusters[group_column].map(cluster_ids)
    assigned = clusters.drop(columns=[group_column])
    assigned.insert(position, "new_item_id", new_item_id)
    return assigned


def resolve_product_ties(
    linkage: pd.DataFrame,
    previous_item_ids: pd.DataFrame,
    keep_previous_link: bool = True,
) -> pd.DataFrame:
    """
    Keep one product per candidate and flag the candidates that had a tie.

    A tie is a candidate matched to several products with the same best score
    (postprocess_matching keeps all of them). The product kept is:
      1) the candidate's previous item_id, when it is among the tied products and
         keep_previous_link is true, so the link is stable from run to run;
      2) otherwise the oldest product, i.e. the smallest numeric product id, the
         same rule as the cluster anchors of assign_linked_ids.py.
    Pass keep_previous_link=False to apply rule 2 to every tie, e.g. after a
    change to it (DAG param recompute_product_ties).

    Args:
        linkage (pd.DataFrame): Product matches, with item_id_candidate and
            item_id_synchro, possibly several rows per candidate.
        previous_item_ids (pd.DataFrame): item_id and PREVIOUS_ITEM_ID_COLUMN of
            the candidates.
        keep_previous_link (bool): Prefer the previous item_id on a tie.

    Returns:
        pd.DataFrame: One row per candidate, with a boolean has_product_tie column.
    """
    tie_counts = linkage.groupby("item_id_candidate")["item_id_synchro"].transform(
        "nunique"
    )
    previous = (
        previous_item_ids[["item_id", PREVIOUS_ITEM_ID_COLUMN]]
        .drop_duplicates(subset="item_id")
        .set_index("item_id")[PREVIOUS_ITEM_ID_COLUMN]
    )
    is_previous = linkage["item_id_synchro"] == linkage["item_id_candidate"].map(
        previous
    )
    product_keys = [
        numeric_id_sort_key(item_id, PRODUCT_ID_PREFIX)
        for item_id in linkage["item_id_synchro"]
    ]
    # Positional assignment, row by row: no index alignment, so no join needed.
    ranked = linkage.assign(
        has_product_tie=tie_counts > 1,
        _is_not_previous=~is_previous if keep_previous_link else False,
        _id_group=[key[0] for key in product_keys],
        _id_number=[key[1] for key in product_keys],
        _id_text=[key[2] for key in product_keys],
    )
    sort_columns = ["_is_not_previous", "_id_group", "_id_number", "_id_text"]
    return (
        ranked.sort_values(["item_id_candidate", *sort_columns], kind="stable")
        .drop_duplicates(subset="item_id_candidate", keep="first")
        .drop(columns=sort_columns)
    )
