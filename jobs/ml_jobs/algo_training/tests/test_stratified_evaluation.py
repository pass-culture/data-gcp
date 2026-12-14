import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

from unittest import mock

import numpy as np
import pandas as pd

from two_towers_model.models.match_model import MatchModel
from two_towers_model.utils import evaluate as evaluation


def fake_data(seed=0):
    rng = np.random.default_rng(seed)
    n = 3000
    # skewed activity: a few heavy users, many light ones -> several core buckets
    users = [f"u{x}" for x in rng.zipf(1.7, n) % 200]
    # a catalogue larger than the top max_k + 100 the evaluation retrieves
    items = [f"i{x}" for x in rng.integers(0, 500, n)]
    clicks = pd.DataFrame({"user_id": users, "item_id": items}).drop_duplicates()
    is_test = rng.random(len(clicks)) < 0.2
    return {
        "train": clicks[~is_test].reset_index(drop=True),
        "test": clicks[is_test].reset_index(drop=True),
    }


def model_for(data, seed=0):
    rng = np.random.default_rng(seed)
    users = pd.unique(pd.concat([data["train"], data["test"]])["user_id"])
    items = pd.unique(pd.concat([data["train"], data["test"]])["item_id"])
    model = MatchModel(user_input=users, item_ids=items, embedding_size=4)
    model.set_embeddings(
        user_embeddings=rng.normal(size=(len(users), 4)),
        item_embeddings=rng.normal(size=(len(items), 4)),
    )
    return model


def run_evaluation(data, model):
    with (
        mock.patch.object(evaluation, "load_data_for_evaluation", return_value=data),
        mock.patch.object(evaluation, "LIST_K", [5, 10]),
        mock.patch.object(evaluation, "EVALUATION_USER_NUMBER", 30),
        mock.patch.object(evaluation, "STRATIFIED_USERS_PER_BUCKET", 8),
    ):
        return evaluation.evaluate(model, "gs://unused", "train", "test", dummy=False)


def test_evaluation_metrics_and_sample_sizes():
    data = fake_data()
    metrics = run_evaluation(data, model_for(data))

    assert "recall_at_10" in metrics and "precision_at_5" in metrics
    user_counts = {
        name: count
        for name, count in metrics.items()
        if name.startswith("n_test_users_")
    }
    assert len(user_counts) >= 2  # several user buckets
    assert all(count <= 8 for count in user_counts.values())  # stratified, capped
    assert any(name.startswith("core_recall_at_10_user_") for name in metrics)
    assert any(name.startswith("core_recall_at_10_item_") for name in metrics)


def test_same_users_on_every_run():
    data = fake_data()
    shuffled = {name: df.sample(frac=1, random_state=1) for name, df in data.items()}
    model = model_for(data)
    # read_from_gcs shuffles rows: the metrics must not depend on the row order
    assert run_evaluation(data, model) == run_evaluation(shuffled, model)
