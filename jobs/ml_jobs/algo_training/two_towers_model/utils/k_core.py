"""K-core of the user-item interaction graph (pure pandas).

The (k_user, k_item)-core keeps the users with at least k_user distinct items and the
items with at least k_item distinct users, once every user and item below its threshold
has been removed, repeated until nothing changes. With k_user = k_item = k it is the
usual k-core of the bipartite graph.

Used to choose which ids get their own embedding (train.id_vocabularies) and to break
the evaluation down by core number (utils/evaluate.py).
"""

from typing import Sequence, Tuple

import numpy as np
import pandas as pd

CORE_BUCKET_BOUNDS: Sequence[int] = (2, 5, 10, 20)
UNSEEN = "unseen"


def distinct_pairs(
    data: pd.DataFrame, user_col: str = "user_id", item_col: str = "item_id"
) -> pd.DataFrame:
    """Distinct (user, item) pairs as strings, without missing ids.

    Strings, as the model's StringLookup layers receive them (train.convert_df_to_tensor_dict).

    >>> data = pd.DataFrame({"user_id": ["1", "1", "2", None], "item_id": ["a", "a", "b", "c"]})
    >>> distinct_pairs(data).values.tolist()
    [['1', 'a'], ['2', 'b']]
    """
    pairs = data[[user_col, item_col]].dropna().drop_duplicates()
    return pairs.astype(str).drop_duplicates().reset_index(drop=True)


def k_core(
    pairs: pd.DataFrame,
    k_user: int,
    k_item: int,
    user_col: str = "user_id",
    item_col: str = "item_id",
) -> pd.DataFrame:
    """Distinct pairs where every user has >= k_user items and every item >= k_item users.

    >>> pairs = pd.DataFrame({"u": [1, 1, 2, 2, 3], "i": ["a", "b", "a", "b", "a"]})
    >>> k_core(pairs, 2, 2, "u", "i").sort_values(["u", "i"]).values.tolist()
    [[1, 'a'], [1, 'b'], [2, 'a'], [2, 'b']]
    >>> len(k_core(pairs, 3, 3, "u", "i"))
    0
    >>> k_core(pairs, 1, 3, "u", "i").values.tolist()  # only item a has 3 users
    [[1, 'a'], [2, 'a'], [3, 'a']]
    """
    pairs = pairs[[user_col, item_col]].drop_duplicates()
    while len(pairs):
        user_degree = pairs[user_col].map(pairs[user_col].value_counts())
        item_degree = pairs[item_col].map(pairs[item_col].value_counts())
        keep = (user_degree >= k_user) & (item_degree >= k_item)
        if keep.all():
            break
        pairs = pairs[keep]
    return pairs.reset_index(drop=True)


def core_numbers(
    pairs: pd.DataFrame, user_col: str = "user_id", item_col: str = "item_id"
) -> Tuple[pd.Series, pd.Series]:
    """Core number of each user and item: the largest k whose k-core contains it.

    k-cores are nested, so each one is computed from the previous one.

    >>> pairs = pd.DataFrame({"u": [1, 1, 2, 2, 3], "i": ["a", "b", "a", "b", "a"]})
    >>> users, items = core_numbers(pairs, "u", "i")
    >>> users.sort_index().to_dict(), items.sort_index().to_dict()
    ({1: 2, 2: 2, 3: 1}, {'a': 2, 'b': 2})
    """
    core = pairs[[user_col, item_col]].drop_duplicates()
    user_core = pd.Series(0, index=pd.unique(core[user_col]), dtype="int64")
    item_core = pd.Series(0, index=pd.unique(core[item_col]), dtype="int64")
    k = 1
    while len(core):
        core = k_core(core, k, k, user_col, item_col)
        user_core.loc[pd.unique(core[user_col])] = k
        item_core.loc[pd.unique(core[item_col])] = k
        k += 1
    return user_core, item_core


def core_bucket(
    core: pd.Series, bounds: Sequence[int] = CORE_BUCKET_BOUNDS
) -> pd.Series:
    """Bucket label of each core number: with bounds (2, 5, 10, 20), core_1, core_2_4,
    core_5_9, core_10_19 and core_20_plus. Missing values (ids absent from training) are
    "unseen".

    >>> core_bucket(pd.Series([1, 2, 4, 5, 19, 20, 300, None])).tolist()
    ['core_1', 'core_2_4', 'core_2_4', 'core_5_9', 'core_10_19', 'core_20_plus', 'core_20_plus', 'unseen']
    """
    edges = [1, *bounds]
    labels = [
        f"core_{low}" if high - low == 1 else f"core_{low}_{high - 1}"
        for low, high in zip(edges[:-1], edges[1:])
    ] + [f"core_{edges[-1]}_plus"]
    values = core.to_numpy(dtype="float64")
    index = np.searchsorted(np.asarray(bounds), values, side="right")
    out = np.where(
        np.isnan(values), UNSEEN, np.asarray(labels)[np.minimum(index, len(bounds))]
    )
    return pd.Series(out, index=core.index)
