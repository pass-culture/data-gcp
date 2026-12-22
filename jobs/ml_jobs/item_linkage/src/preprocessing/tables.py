"""Split the cleaned candidates and sources between the two workflows."""

import pandas as pd

from src.preprocessing.constants import SYNCHRO_SUBCATEGORIES


def filter_candidates(
    linkage_type: str,
    data: pd.DataFrame,
    unmatched_elements_ids: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """
    Filter candidates according to the linkage type.
    """
    if linkage_type == "product":
        return data[data.offer_subcategory_id.isin(SYNCHRO_SUBCATEGORIES)]
    elif linkage_type == "offer":
        data_offer = data[~data.offer_subcategory_id.isin(SYNCHRO_SUBCATEGORIES)]
        if unmatched_elements_ids is not None:
            unmatched_candidates = data.merge(
                unmatched_elements_ids, on="item_id", how="inner"
            )
            return pd.concat([data_offer, unmatched_candidates], ignore_index=True)
        return data_offer

    return data
