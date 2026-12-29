"""Offer candidates: selected by subcategory, plus the offers a previous workflow did not match."""

from typing import Optional

import pandas as pd

# Columns the selection reads; the pool has more (text, vector, previous_item_id, booking_count).
REQUIRED_COLUMNS = ["item_id", "offer_subcategory_id"]


def select_offers(
    data: pd.DataFrame,
    subcategories: Optional[list[str]],
    excluded_subcategories: list[str],
    unmatched_ids: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Return the offers of `data` that a workflow links.

    - `subcategories`: keep only these subcategories;
    - otherwise keep every subcategory but `excluded_subcategories`, and add the offers of `data` listed in
      `unmatched_ids` (the offers the previous workflow did not match).

    >>> pool = pd.DataFrame({"item_id": ["a", "b", "c"], "offer_subcategory_id": ["LIVRE_PAPIER", "CONCERT", "CD"]})
    >>> select_offers(pool, ["LIVRE_PAPIER"], [])["item_id"].tolist()
    ['a']
    >>> select_offers(pool, None, ["LIVRE_PAPIER", "CD"], pd.DataFrame({"item_id": ["a"]}))["item_id"].tolist()
    ['b', 'a']
    """
    missing = [column for column in REQUIRED_COLUMNS if column not in data.columns]
    if missing:
        raise ValueError(f"Candidates pool is missing columns {missing}")
    if subcategories is not None:
        return data[data.offer_subcategory_id.isin(subcategories)]
    kept = data[~data.offer_subcategory_id.isin(excluded_subcategories)]
    if unmatched_ids is None:
        return kept
    # Many to many: the pool is unique per item_id only if the embedding table is (see the plan, step 3).
    unmatched = data.merge(
        unmatched_ids, on="item_id", how="inner", validate="many_to_many"
    )
    return pd.concat([kept, unmatched], ignore_index=True)
