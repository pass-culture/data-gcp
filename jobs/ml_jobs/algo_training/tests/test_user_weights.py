import json
import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model import train as train_module  # noqa: E402
from two_towers_model.models.two_towers_model import (  # noqa: E402
    TEMPERATURE,
    TwoTowersModel,
)
from two_towers_model.train import (  # noqa: E402
    compute_candidate_sampling_probabilities,
    convert_df_to_tensor_dict,
    load_training_options,
    user_sample_weights,
)
from two_towers_model.utils.export import build_manifest  # noqa: E402

CONFIGS = os.path.join(os.path.dirname(__file__), "..", "two_towers_model", "configs")
USER_CONFIG = OrderedDict([("user_id", {"type": "string", "embedding_size": 4})])
ITEM_CONFIG = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])


def make_data():
    return pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u1", "u2", "u3", "u4"],
            "item_id": ["a", "b", "c", "d", "e", "f"],
        }
    ).pipe(compute_candidate_sampling_probabilities)


def make_model(data, user_weight_power=0.0):
    tf.random.set_seed(0)
    model = TwoTowersModel(
        data=data,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=["user_id"],
        item_columns=["item_id"],
        embedding_size=3,
        bidirectional_loss=True,
        loss_lambda=0.75,
        user_weight_power=user_weight_power,
    )
    model.set_task()
    return model


def per_row_losses(model, features):
    """Cross-entropy of each row, both directions, computed by hand."""
    users = model.user_model({"user_id": features["user_id"]}).numpy()
    items = model.item_model({"item_id": features["item_id"]}).numpy()
    scores = users @ items.T / TEMPERATURE
    u2i = scores - np.log(np.clip(features["candidate_sampling_probability"], 1e-6, 1))
    i2u = scores.T - np.log(np.clip(features["user_sampling_probability"], 1e-6, 1))

    def cross_entropy(logits):
        log_softmax = logits - np.log(np.exp(logits).sum(axis=1, keepdims=True))
        return -np.diag(log_softmax)

    return cross_entropy(u2i), cross_entropy(i2u)


def test_user_sample_weights_mean_one_and_ratio():
    weights = user_sample_weights(make_data()["user_id"], 0.5)
    np.testing.assert_allclose(weights.mean(), 1.0, rtol=1e-6)
    # u1 has 3 rows, u2 has 1: weight ratio 1 / sqrt(3)
    np.testing.assert_allclose(weights[0] / weights[3], 1 / np.sqrt(3), rtol=1e-6)
    assert weights.dtype == np.float32
    np.testing.assert_array_equal(user_sample_weights(make_data()["user_id"], 0.0), 1.0)


def test_weighted_loss_is_the_weighted_mean_of_row_losses():
    data = make_data()
    model = make_model(data)
    features = convert_df_to_tensor_dict(data)
    u2i, i2u = per_row_losses(model, features)

    unweighted = float(model.compute_loss(features, training=False))
    np.testing.assert_allclose(
        unweighted, 0.75 * u2i.mean() + 0.25 * i2u.mean(), rtol=1e-4
    )

    weights = user_sample_weights(data["user_id"], 0.5)
    weighted = float(
        model.compute_loss({**features, "sample_weight": weights}, training=False)
    )
    np.testing.assert_allclose(
        weighted,
        0.75 * (weights * u2i).mean() + 0.25 * (weights * i2u).mean(),
        rtol=1e-4,
    )
    # all-ones weights: same loss as without weights
    ones = float(
        model.compute_loss(
            {**features, "sample_weight": np.ones(len(data), np.float32)},
            training=False,
        )
    )
    np.testing.assert_allclose(ones, unweighted, rtol=1e-6)


def test_trains_with_weighted_training_and_unweighted_validation():
    data = make_data()
    model = make_model(data, user_weight_power=0.5)
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    train = data.assign(sample_weight=user_sample_weights(data["user_id"], 0.5))
    train_ds = tf.data.Dataset.from_tensor_slices(
        convert_df_to_tensor_dict(train)
    ).batch(3)
    val_ds = tf.data.Dataset.from_tensor_slices(convert_df_to_tensor_dict(data)).batch(
        3
    )
    history = model.fit(train_ds, validation_data=val_ds, epochs=2, verbose=0).history
    assert np.isfinite(history["epoch_loss"]).all()
    assert np.isfinite(history["val_epoch_loss"]).all()
    assert (
        build_manifest(model, USER_CONFIG, ITEM_CONFIG)["task"]["user_weight_power"]
        == 0.5
    )


def test_options_default_and_variant(monkeypatch):
    monkeypatch.setattr(train_module, "MODEL_DIR", os.path.dirname(CONFIGS))
    monkeypatch.setattr(train_module, "CONFIGS_PATH", "configs")
    assert load_training_options("at-date-features")["user_weight_power"] == 0.0
    assert load_training_options("default-features")["user_weight_power"] == 0.0
    assert load_training_options("at-date-userw05")["user_weight_power"] == 0.5
    variant = json.load(open(os.path.join(CONFIGS, "at-date-userw05.json")))
    reference = json.load(open(os.path.join(CONFIGS, "at-date-features.json")))
    variant["training"].pop("user_weight_power")
    assert variant == reference  # only the weighting differs
