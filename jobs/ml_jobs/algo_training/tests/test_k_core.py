import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import networkx as nx
import numpy as np
import pandas as pd

from two_towers_model.utils.evaluate import compute_core_bucket_recalls
from two_towers_model.utils.k_core import core_bucket, core_numbers, k_core


def random_pairs(n_pairs=600, n_users=80, n_items=50, seed=0):
    rng = np.random.default_rng(seed)
    # Skewed degrees, as in real clicks: a few heavy users and popular items
    users = rng.zipf(1.6, n_pairs) % n_users
    items = rng.zipf(1.4, n_pairs) % n_items
    return pd.DataFrame(
        {"user_id": [f"u{u}" for u in users], "item_id": [f"i{i}" for i in items]}
    ).drop_duplicates()


def networkx_graph(pairs):
    graph = nx.Graph()
    graph.add_edges_from(zip("u:" + pairs["user_id"], "i:" + pairs["item_id"]))
    return graph


def test_core_numbers_match_networkx():
    pairs = random_pairs()
    user_core, item_core = core_numbers(pairs)
    expected = nx.core_number(networkx_graph(pairs))

    assert user_core.to_dict() == {
        user: expected[f"u:{user}"] for user in pairs["user_id"].unique()
    }
    assert item_core.to_dict() == {
        item: expected[f"i:{item}"] for item in pairs["item_id"].unique()
    }


def test_k_core_matches_networkx_for_equal_thresholds():
    pairs = random_pairs(seed=1)
    for k in (1, 2, 3, 5):
        core = k_core(pairs, k, k)
        expected = nx.k_core(networkx_graph(pairs), k)
        assert len(core) == expected.number_of_edges()
        assert set("u:" + core["user_id"]) | set("i:" + core["item_id"]) == set(
            expected.nodes
        )


def test_k_core_with_different_thresholds_meets_both():
    core = k_core(random_pairs(seed=2), k_user=2, k_item=4)
    assert core["user_id"].value_counts().min() >= 2
    assert core["item_id"].value_counts().min() >= 4


def test_core_bucket_with_custom_bounds():
    assert core_bucket(pd.Series([1, 2, 3, 9]), bounds=(3,)).tolist() == [
        "core_1_2",
        "core_1_2",
        "core_3_plus",
        "core_3_plus",
    ]


def test_core_bucket_recalls_by_user_and_item_bucket():
    test = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u2"],
            "item_id": ["a", "b", "a", "c"],
        }
    )
    predictions = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u2"],
            "item_id": ["a", "b", "c", "d"],
            "score": [0.9, 0.8, 0.9, 0.1],
        }
    )
    users = pd.Series({"u1": "core_20_plus", "u2": "core_1"})
    items = pd.Series({"a": "core_5_9", "b": "core_5_9", "c": "unseen"})

    metrics = compute_core_bucket_recalls(test, predictions, users, items, k=1)

    # u1: top-1 = a, relevant a, b -> 1/2; u2: top-1 = c, relevant a, c -> 1/2
    assert metrics["core_recall_at_1_user_core_20_plus"] == 0.5
    assert metrics["core_recall_at_1_user_core_1"] == 0.5
    # items core_5_9: u1 finds a (1/2), u2 misses a (0/1) -> mean 0.25
    assert metrics["core_recall_at_1_item_core_5_9"] == 0.25
    # item c (unseen in training): only u2, found
    assert metrics["core_recall_at_1_item_unseen"] == 1.0
