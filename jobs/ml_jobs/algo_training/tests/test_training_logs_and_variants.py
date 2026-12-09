import json
import os
from collections import OrderedDict

os.environ["TF_USE_LEGACY_KERAS"] = "1"

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402
import tensorflow as tf  # noqa: E402

from two_towers_model import train as train_module  # noqa: E402
from two_towers_model.models.two_towers_model import TwoTowersModel  # noqa: E402
from two_towers_model.train import (  # noqa: E402
    compute_candidate_sampling_probabilities,
    convert_df_to_tensor_dict,
    latest_feature_rows,
    load_training_options,
    with_id_column,
)
from two_towers_model.utils.callbacks import epoch_metrics  # noqa: E402
from two_towers_model.utils.export import build_manifest  # noqa: E402

CONFIGS = os.path.join(os.path.dirname(__file__), "..", "two_towers_model", "configs")

# user tower from features only: user_id is not a feature
USER_CONFIG = OrderedDict([("user_age", {"type": "int", "embedding_size": 1})])
ITEM_CONFIG = OrderedDict([("item_id", {"type": "string", "embedding_size": 4})])


def make_data():
    return pd.DataFrame(
        {
            "user_id": ["u1", "u2", "u3", "u1", "u2", "u4"],
            "user_age": [17, 18, 18, 17, 18, 16],
            "item_id": ["a", "b", "c", "b", "a", "c"],
            "event_date": pd.to_datetime(
                ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"] * 1
                + ["2026-01-05", "2026-01-06"]
            ),
        }
    )


def test_user_tower_without_user_id_trains_and_logs_both_directions():
    data = make_data()
    user_data_columns = with_id_column(list(USER_CONFIG), "user_id")
    assert user_data_columns == ["user_id", "user_age"]
    frame = data[user_data_columns + list(ITEM_CONFIG)].pipe(
        compute_candidate_sampling_probabilities
    )
    model = TwoTowersModel(
        data=frame,
        user_features_config=USER_CONFIG,
        item_features_config=ITEM_CONFIG,
        user_columns=list(USER_CONFIG),
        item_columns=list(ITEM_CONFIG),
        embedding_size=3,
        remove_accidental_hits=True,
        bidirectional_loss=True,
        loss_lambda=0.75,
    )
    model.set_task()
    model.compile(optimizer=tf.keras.optimizers.Adam(0.01))
    dataset = tf.data.Dataset.from_tensor_slices(
        convert_df_to_tensor_dict(frame)
    ).batch(3)
    history = model.fit(dataset, validation_data=dataset, epochs=2, verbose=0).history

    for name in ("user_to_item_loss", "item_to_user_loss"):
        assert len(history[name]) == 2
        assert len(history[f"val_{name}"]) == 2
    # epoch means: the total is the weighted sum of the two directions
    # ("val_loss" is the last batch's value only, as Keras logs it)
    np.testing.assert_allclose(
        history["val_epoch_loss"][-1],
        0.75 * history["val_user_to_item_loss"][-1]
        + 0.25 * history["val_item_to_user_loss"][-1],
        rtol=1e-4,
    )
    # one final embedding per user id, from its most recent features
    users = latest_feature_rows(data, user_data_columns, key="user_id")
    assert users.columns.tolist() == ["user_id", "user_age"]
    assert sorted(users["user_id"]) == ["u1", "u2", "u3", "u4"]
    assert model.user_model.predict(
        tf.data.Dataset.from_tensor_slices(convert_df_to_tensor_dict(users)).batch(2),
        verbose=0,
    ).shape == (4, 3)

    manifest = build_manifest(model, USER_CONFIG, ITEM_CONFIG)
    assert manifest["towers"]["user_tower"]["id_feature"] is None
    assert manifest["towers"]["item_tower"]["id_feature"] == "item_id"


def test_epoch_metrics_include_every_log_and_learning_rate():
    model = tf.keras.Sequential([tf.keras.layers.Dense(1)])
    model.compile(optimizer=tf.keras.optimizers.Adam(0.005), loss="mse")
    metrics = epoch_metrics(
        {"loss": 1.5, "val_loss": np.float32(2.0), "val_item_to_user_loss": 2.5}, model
    )
    assert metrics["val_loss"] == 2.0
    assert metrics["val_item_to_user_loss"] == 2.5
    assert metrics["learning_rate"] == pytest.approx(0.005)


def test_training_options_defaults_and_config_variants(monkeypatch):
    monkeypatch.setattr(train_module, "MODEL_DIR", os.path.dirname(CONFIGS))
    monkeypatch.setattr(train_module, "CONFIGS_PATH", "configs")
    default = load_training_options("default-features")
    assert default["lr_patience"] == 2
    assert default["early_stopping_patience"] == 10
    assert default["min_delta"] == 0.001
    assert default["monitor"] == "val_loss"

    for name in (
        "at-date-features",
        "at-date-dropout03",
        "at-date-no-uid",
        "at-date-id8-do05",
        "at-date-id8",
        "at-date-do05",
    ):
        options = load_training_options(name)
        assert options["early_stopping_patience"] == 10
        assert options["monitor"] == "val_epoch_loss"
        config = json.load(open(os.path.join(CONFIGS, f"{name}.json")))
        users, items = config["user_embedding_layers"], config["item_embedding_layers"]
        if name.endswith("no-uid"):
            assert "user_id" not in users
        else:
            variant = name.removeprefix("at-date-")
            expected = {"dropout03": 0.3, "id8-do05": 0.5, "do05": 0.5}.get(
                variant, 0.1
            )
            size = 8 if variant in ("id8-do05", "id8") else 32
            for ids in (users["user_id"], items["item_id"]):
                assert ids["id_dropout"] == expected
                assert ids["embedding_size"] == size


# Exploration grid: id embedding size x id dropout x user weighting, everything else
# identical to the reference at-date-features
GRID = {
    "at-date-features": (32, 0.1, 0.0),
    "at-date-id8": (8, 0.1, 0.0),
    "at-date-do05": (32, 0.5, 0.0),
    "at-date-id8-do05": (8, 0.5, 0.0),
    "at-date-uw05": (32, 0.1, 0.5),
    "at-date-id8-uw05": (8, 0.1, 0.5),
    "at-date-do05-uw05": (32, 0.5, 0.5),
    "at-date-id8-do05-uw05": (8, 0.5, 0.5),
}


def test_exploration_grid_changes_only_its_three_parameters():
    reference = json.load(open(os.path.join(CONFIGS, "at-date-features.json")))
    for name, (size, dropout, power) in GRID.items():
        config = json.load(open(os.path.join(CONFIGS, f"{name}.json")))
        for tower, key in (
            ("user_embedding_layers", "user_id"),
            ("item_embedding_layers", "item_id"),
        ):
            assert config[tower][key]["embedding_size"] == size, name
            assert config[tower][key]["id_dropout"] == dropout, name
        assert config["training"].get("user_weight_power", 0.0) == power, name
        # apart from these three, identical to the reference
        for tower, key in (
            ("user_embedding_layers", "user_id"),
            ("item_embedding_layers", "item_id"),
        ):
            config[tower][key] = reference[tower][key]
        config["training"].pop("user_weight_power", None)
        assert config == reference, name
        # VM name with the config fits the GCE 63-character limit
        assert len(f"kubernetes-prod-two-towers-test-vb-prod-{name}") <= 63, name


# Without user_id (user tower from features only): item id size x item id dropout x
# user weighting, everything else identical to at-date-no-uid
NO_UID = {
    "at-date-no-uid": (32, 0.1, 0.0),
    "at-date-no-uid-uw05": (32, 0.1, 0.5),
    "at-date-no-uid-id8-do05": (8, 0.5, 0.0),
}


def test_no_user_id_variants():
    reference = json.load(open(os.path.join(CONFIGS, "at-date-no-uid.json")))
    with_uid = json.load(open(os.path.join(CONFIGS, "at-date-features.json")))
    # the no-uid reference is at-date-features without the user_id feature
    expected = json.loads(json.dumps(with_uid))
    del expected["user_embedding_layers"]["user_id"]
    assert reference == expected
    for name, (size, dropout, power) in NO_UID.items():
        config = json.load(open(os.path.join(CONFIGS, f"{name}.json")))
        assert "user_id" not in config["user_embedding_layers"], name
        item_id = config["item_embedding_layers"]["item_id"]
        assert (item_id["embedding_size"], item_id["id_dropout"]) == (
            size,
            dropout,
        ), name
        assert config["training"].get("user_weight_power", 0.0) == power, name
        config["item_embedding_layers"]["item_id"] = reference["item_embedding_layers"][
            "item_id"
        ]
        config["training"].pop("user_weight_power", None)
        assert config == reference, name
        assert len(f"kubernetes-prod-two-towers-test-vb-prod-{name}") <= 63, name
