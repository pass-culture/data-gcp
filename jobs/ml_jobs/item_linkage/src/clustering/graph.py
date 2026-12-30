"""Connected components of the matched pairs: which offers form one cluster. Its id is chosen by identity/ids.py."""

import networkx as nx
import pandas as pd

COMPONENT_COLUMN = "component"


def label_components(linked_offers: pd.DataFrame, min_edges: int) -> pd.DataFrame:
    """Label each matched pair with its connected component, and drop the small components.

    Each pair is an edge between item_id_synchro and item_id_candidate. A component is kept when it has at least
    `min_edges` pairs, self-pairs included (clustering.min_edges of the workflow config).

    >>> pairs = pd.DataFrame({"item_id_synchro": ["a", "b", "c"], "item_id_candidate": ["b", "a", "c"]})
    >>> label_components(pairs, min_edges=2)["item_id_synchro"].tolist()
    ['a', 'b']
    """
    G = nx.Graph()
    edges = linked_offers[["item_id_synchro", "item_id_candidate"]].values.tolist()
    G.add_edges_from(edges)
    component_of = {}
    for index, component in enumerate(nx.connected_components(G)):
        for offer_id in component:
            component_of[offer_id] = index
    labelled = linked_offers.assign(
        **{COMPONENT_COLUMN: linked_offers["item_id_synchro"].map(component_of)}
    )
    counts = labelled.groupby(COMPONENT_COLUMN)[COMPONENT_COLUMN].transform("size")
    return labelled[counts >= min_edges]


def post_process_graph_matching(
    linked_offers_w_group: pd.DataFrame, group_column: str = COMPONENT_COLUMN
) -> pd.DataFrame:
    """Return one row per (offer, group): both sides of every pair but self-pairs, deduplicated."""
    linked_offers_w_id_clean = linked_offers_w_group[
        linked_offers_w_group["item_id_synchro"]
        != linked_offers_w_group["item_id_candidate"]
    ]
    df_left = linked_offers_w_id_clean[["item_id_synchro", group_column]].rename(
        columns={"item_id_synchro": "item_id"}
    )
    df_right = linked_offers_w_id_clean[["item_id_candidate", group_column]].rename(
        columns={"item_id_candidate": "item_id"}
    )
    linked_offers_w_id_clean = pd.concat([df_left, df_right]).drop_duplicates()
    linked_offers_w_id_clean = linked_offers_w_id_clean.rename(
        columns={"item_id": "item_id_candidate"}
    )
    return linked_offers_w_id_clean


def build_clusters(linked_offers: pd.DataFrame, min_edges: int) -> pd.DataFrame:
    """Return one row per clustered offer: item_id_candidate, its component, and the candidate columns."""
    linked_offers_w_component = label_components(linked_offers, min_edges)
    linked_offers_w_component_clean = post_process_graph_matching(
        linked_offers_w_component
    )
    return linked_offers_w_component_clean.merge(
        linked_offers[
            [col for col in linked_offers.columns if col.endswith("candidate")]
        ],
        on=["item_id_candidate"],
        how="left",
        validate="one_to_many",
    ).drop_duplicates()
