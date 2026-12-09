import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402

from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.train import embed_rows  # noqa: E402
from two_towers_model.utils import evaluate as evaluate_module  # noqa: E402
from two_towers_model.utils.evaluate import (  # noqa: E402
    EVAL_EMBEDDINGS,
    evaluate_at_cutoff,
    top_k_predictions,
)


def embeddings(ids, vectors, column):
    return pd.DataFrame({column: ids, "embedding": [np.float32(v) for v in vectors]})


def test_top_k_predictions_ranks_by_dot_product():
    users = embeddings(["u1", "u2"], [[1, 0], [0, 1]], "user_id")
    items = embeddings(["a", "b", "c"], [[0.9, 0.1], [0.1, 0.9], [0.5, 0.5]], "item_id")
    predictions = top_k_predictions(users, items, np.array(["u1", "u2"]), k=2)
    top = predictions.groupby("user_id")["item_id"].apply(list).to_dict()
    assert top == {"u1": ["a", "c"], "u2": ["b", "c"]}


def test_evaluate_at_cutoff_reports_segments_and_baselines(monkeypatch):
    # u1 is warm (clicked "a" before T), u2 is cold; "c" is a cold item.
    train = pd.DataFrame({"user_id": ["u1", "u3"], "item_id": ["a", "b"]})
    test = pd.DataFrame({"user_id": ["u1", "u2", "u2"], "item_id": ["b", "c", "d"]})
    tables = {
        "train": train,
        "test": test,
        EVAL_EMBEDDINGS["user"]: embeddings(
            ["u1", "u2"], [[0.1, 0.9], [0.9, 0.1]], "user_id"
        ),
        # "d" is not bookable at T: not a candidate
        EVAL_EMBEDDINGS["item"]: embeddings(
            ["a", "b", "c"], [[1, 0], [0, 1], [1, 0.05]], "item_id"
        ),
    }
    monkeypatch.setattr(
        evaluate_module, "read_from_gcs", lambda path, name, **kwargs: tables[name]
    )
    monkeypatch.setattr(evaluate_module, "LIST_K", [1, 2])

    metrics = evaluate_at_cutoff("gs://x", "train", "test", dummy=True)

    assert metrics["test_click_share_in_candidates"] == pytest.approx(2 / 3)
    assert metrics["cold_user_share"] == 0.5
    assert metrics["cold_item_click_share"] == pytest.approx(2 / 3)
    # u1 -> "b" (its clicked "a" is filtered), u2 -> "c": both found at k=1
    assert metrics["warm_user_recall_at_1"] == 1.0
    assert metrics["cold_user_recall_at_1"] == 0.5  # "d" is not a candidate
    assert metrics["cold_item_recall_at_1"] == 0.5
    for prefix in ("", "popular_", "random_"):
        assert f"{prefix}recall_at_2" in metrics


def test_embed_rows_uses_the_tower():
    data = pd.DataFrame({"user_id": ["u1", "u2"], "item_id": ["a", "b"]})
    config = OrderedDict([("user_id", {"type": "string", "embedding_size": 4})])
    item_config = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])
    model = TwoTowersModel(
        data=data,
        user_features_config=config,
        item_features_config=item_config,
        user_columns=["user_id"],
        item_columns=["item_id"],
        embedding_size=3,
    )
    out = embed_rows(model.user_model, data, ["user_id"], "user_id", batch_size=1)
    assert out["user_id"].tolist() == ["u1", "u2"]
    assert np.stack(out["embedding"].to_numpy()).shape == (2, 3)
    np.testing.assert_allclose(
        np.linalg.norm(np.stack(out["embedding"].to_numpy()), axis=1), 1.0, rtol=1e-5
    )


def test_evaluate_at_cutoff_reads_the_run_tag_folder(monkeypatch):
    train = pd.DataFrame({"user_id": ["u1"], "item_id": ["a"]})
    test = pd.DataFrame({"user_id": ["u1"], "item_id": ["b"]})
    tables = {
        "train": train,
        "test": test,
        "runs/cfg/eval_user_embeddings": embeddings(["u1"], [[0.0, 1.0]], "user_id"),
        "runs/cfg/eval_item_embeddings": embeddings(
            ["a", "b"], [[1.0, 0.0], [0.0, 1.0]], "item_id"
        ),
    }
    monkeypatch.setattr(
        evaluate_module, "read_from_gcs", lambda path, name, **kwargs: tables[name]
    )
    monkeypatch.setattr(evaluate_module, "LIST_K", [1])
    metrics = evaluate_at_cutoff("gs://x", "train", "test", dummy=False, run_tag="cfg")
    assert metrics["recall_at_1"] == 1.0
