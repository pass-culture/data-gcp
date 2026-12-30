"""Product targets: one row per backend product item (`product-<product_id>`), selected by subcategory."""

import pandas as pd

REQUIRED_COLUMNS = ["item_id", "offer_subcategory_id"]


def select_products(data: pd.DataFrame, subcategories: list[str]) -> pd.DataFrame:
    """Return the products of `data` in `subcategories`.

    >>> sources = pd.DataFrame({"item_id": ["product-1", "product-2"], "offer_subcategory_id": ["LIVRE_PAPIER", "CONCERT"]})
    >>> select_products(sources, ["LIVRE_PAPIER"])["item_id"].tolist()
    ['product-1']
    """
    missing = [column for column in REQUIRED_COLUMNS if column not in data.columns]
    if missing:
        raise ValueError(f"Product sources are missing columns {missing}")
    return data[data.offer_subcategory_id.isin(subcategories)]
