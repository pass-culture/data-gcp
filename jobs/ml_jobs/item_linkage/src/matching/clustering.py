"""Group linked offers into clusters with stable ids."""

import networkx as nx
import pandas as pd
from loguru import logger

from src.matching.constants import CLUSTER_ID_PREFIX, OFFER_ID_PREFIX


def _anchor_sort_key(item_id: str) -> tuple[int, int, str]:
    """Order item ids by numeric offer_id (oldest first).

    Numeric "offer-<n>" ids always sort before any other id, and are compared as
    integers ("offer-9" < "offer-10"). Unexpected ids fall back to string order so
    the result stays deterministic instead of failing.
    """
    raw_id = str(item_id).removeprefix(OFFER_ID_PREFIX)
    if raw_id.isdecimal():
        return (0, int(raw_id), "")
    return (1, 0, str(item_id))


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


def build_graph_and_assign_ids(linked_offers: pd.DataFrame) -> pd.DataFrame:
    G = nx.Graph()
    edges = linked_offers[["item_id_synchro", "item_id_candidate"]].values.tolist()
    G.add_edges_from(edges)

    offer_id_mapping = {}
    for component in nx.connected_components(G):
        cluster_id = assign_cluster_id(component)
        for offer_id in component:
            offer_id_mapping[offer_id] = cluster_id

    linked_offers["new_item_id"] = linked_offers["item_id_synchro"].map(
        offer_id_mapping
    )
    counts = linked_offers.groupby("new_item_id")["new_item_id"].transform("size")
    linked_offers = linked_offers[counts > 1]
    return linked_offers


def post_process_graph_matching(linked_offers_w_id: pd.DataFrame) -> pd.DataFrame:
    linked_offers_w_id_clean = linked_offers_w_id[
        linked_offers_w_id["item_id_synchro"] != linked_offers_w_id["item_id_candidate"]
    ]

    df_left = linked_offers_w_id_clean[["item_id_synchro", "new_item_id"]].rename(
        columns={"item_id_synchro": "item_id"}
    )
    df_right = linked_offers_w_id_clean[["item_id_candidate", "new_item_id"]].rename(
        columns={"item_id_candidate": "item_id"}
    )
    linked_offers_w_id_clean = pd.concat([df_left, df_right]).drop_duplicates()
    linked_offers_w_id_clean = linked_offers_w_id_clean.rename(
        columns={"item_id": "item_id_candidate"}
    )
    return linked_offers_w_id_clean


def assign_clusters(linked_offers: pd.DataFrame) -> pd.DataFrame:
    """
    Cluster linked offers and return one row per (offer, cluster).

    Args:
        linked_offers (pd.DataFrame): Offer-workflow links, with the
            `*_candidate` columns of each offer.

    Returns:
        pd.DataFrame: `item_id_candidate`, `new_item_id` and the offer's
        `*_candidate` columns.
    """
    linked_offers_w_id = build_graph_and_assign_ids(linked_offers)
    linked_offers_w_id_clean = post_process_graph_matching(linked_offers_w_id)
    return linked_offers_w_id_clean.merge(
        linked_offers[
            [col for col in linked_offers.columns if col.endswith("candidate")]
        ],
        on=["item_id_candidate"],
        how="left",
    ).drop_duplicates()
