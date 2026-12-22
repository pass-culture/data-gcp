"""Split the cleaned candidates and sources between the two workflows."""

import pandas as pd

from src.preprocessing.constants import ANCHOR_COLUMN, SYNCHRO_SUBCATEGORIES


def _is_anchor(data: pd.DataFrame) -> pd.Series:
    """Rows flagged as identifier anchors; all False when the column is absent (sources)."""
    if ANCHOR_COLUMN not in data.columns:
        return pd.Series(False, index=data.index)
    return data[ANCHOR_COLUMN].eq(True)


def filter_candidates(
    linkage_type: str,
    data: pd.DataFrame,
    unmatched_elements_ids: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """
    Keep the rows of one workflow.

    - `product`: synchro subcategories, identifier anchors excluded (their item is
      decided by their identifier).
    - `offer`: the other subcategories, the identifier anchors of every subcategory
      (so the clusters they fall in can take their item), and the synchro
      candidates the product workflow did not match (`unmatched_elements_ids`).

    Anchors are only flagged when `identifier_linkage` is `live`.
    """
    is_synchro = data.offer_subcategory_id.isin(SYNCHRO_SUBCATEGORIES)
    is_anchor = _is_anchor(data)
    if linkage_type == "product":
        return data[is_synchro & ~is_anchor]
    elif linkage_type == "offer":
        data_offer = data[~is_synchro | is_anchor]
        if unmatched_elements_ids is not None:
            unmatched_candidates = data[is_synchro & ~is_anchor].merge(
                unmatched_elements_ids, on="item_id", how="inner"
            )
            return pd.concat([data_offer, unmatched_candidates], ignore_index=True)
        return data_offer

    return data
