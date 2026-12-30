"""Output contract of every workflow: `links`, one row per linked offer, loaded into sandbox.linked_<workflow>.

build_mapping.sql merges the linked_<workflow> tables by workflow priority, so every workflow writes the same
columns. `content_hash` joins them at step 5. The offers a workflow did not link are in <run>/<workflow>/unmatched.
"""

import pandas as pd

from src.constants import OFFER_ID_PREFIX

LINK_COLUMNS = ["offer_id", "item_id", "link_method", "has_product_tie"]


def build_links(
    item_id_candidate: pd.Series,
    item_id: pd.Series,
    link_method: str,
    has_product_tie: pd.Series | bool,
) -> pd.DataFrame:
    """Return the links table: offer_id is item_id_candidate without its offer- prefix (STRING).

    Raises:
        ValueError: a null id, or an offer with more than one link.

    >>> build_links(pd.Series(["offer-42"]), pd.Series(["product-7"]), "product_linkage", False).to_dict("records")
    [{'offer_id': '42', 'item_id': 'product-7', 'link_method': 'product_linkage', 'has_product_tie': False}]
    """
    links = pd.DataFrame(
        {
            "offer_id": item_id_candidate.astype(str)
            .str.replace(OFFER_ID_PREFIX, "", regex=False)
            .to_numpy(),
            "item_id": item_id.astype(str).to_numpy(),
            "link_method": link_method,
            "has_product_tie": has_product_tie
            if isinstance(has_product_tie, bool)
            else has_product_tie.astype(bool).to_numpy(),
        },
        columns=LINK_COLUMNS,
    )
    if item_id_candidate.isna().any() or item_id.isna().any():
        raise ValueError("links: null offer or item id")
    duplicated = links["offer_id"].duplicated()
    if duplicated.any():
        raise ValueError(
            f"links: {int(duplicated.sum())} offers have more than one link, "
            f"e.g. {links.loc[duplicated, 'offer_id'].head(3).tolist()}"
        )
    return links
